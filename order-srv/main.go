package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	pb "amazon-saga-go/pb"

	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	orderPending       = "PENDING"
	orderEventType     = "OrderCreated"
	idempotencyHeader  = "idempotency-key"
	outboxPollInterval = time.Second
	outboxLease        = 30 * time.Second
)

var errIdempotencyConflict = errors.New("idempotency key was already used for a different order")

type Order struct {
	gorm.Model
	CustomerID     string
	ProductID      string
	Quantity       int32
	Price          float64
	Status         string
	IdempotencyKey string `gorm:"not null;default:'';uniqueIndex:idx_orders_idempotency_key,where:idempotency_key <> ''"`
}

type OutboxMessage struct {
	ID            uint       `gorm:"primaryKey"`
	EventType     string     `gorm:"not null"`
	AggregateID   string     `gorm:"not null"`
	Payload       string     `gorm:"type:jsonb;not null"`
	CreatedAt     time.Time  `gorm:"not null"`
	PublishedAt   *time.Time `gorm:"index:idx_outbox_pending,priority:1"`
	Attempts      int        `gorm:"not null;default:0"`
	NextAttemptAt time.Time  `gorm:"not null;index:idx_outbox_pending,priority:2"`
	LockedUntil   *time.Time `gorm:"index:idx_outbox_pending,priority:3"`
	LastError     string     `gorm:"type:text"`
}

type OrderCreatedEvent struct {
	OrderId   string `json:"order_id"`
	ProductId string `json:"product_id"`
	Quantity  int32  `json:"quantity"`
	Status    string `json:"status"`
}

type InventoryProcessedEvent struct {
	OrderId   string `json:"order_id"`
	ProductId string `json:"product_id"`
	Quantity  int32  `json:"quantity"`
	Status    string `json:"status"`
}

type OrderServer struct {
	pb.UnimplementedOrderAPIServer
	db *gorm.DB
}

func (s *OrderServer) getOrderStatus(w http.ResponseWriter, r *http.Request) {
	orderIDText := r.PathValue("orderID")
	if !strings.HasPrefix(orderIDText, "ORD-") {
		http.Error(w, "invalid order ID", http.StatusBadRequest)
		return
	}
	orderIDText = strings.TrimPrefix(orderIDText, "ORD-")
	orderID, err := strconv.ParseUint(orderIDText, 10, 64)
	if err != nil || orderID == 0 {
		http.Error(w, "invalid order ID", http.StatusBadRequest)
		return
	}

	var order Order
	err = s.db.WithContext(r.Context()).First(&order, "id = ?", orderID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		http.Error(w, "order not found", http.StatusNotFound)
		return
	}
	if err != nil {
		log.Printf("Error loading order %s: %v", r.PathValue("orderID"), err)
		http.Error(w, "could not load order", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(struct {
		OrderID string `json:"order_id"`
		Status  string `json:"status"`
	}{
		OrderID: fmt.Sprintf("ORD-%d", order.ID),
		Status:  order.Status,
	}); err != nil {
		log.Printf("Error writing order status response: %v", err)
	}
}

func consumeInventoryEvents(ctx context.Context, db *gorm.DB, brokers []string) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   "inventory-events",
		GroupID: "order-service",
	})
	defer reader.Close()

	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			return fmt.Errorf("error reading inventory event: %w", err)
		}

		var event InventoryProcessedEvent
		if err := json.Unmarshal(message.Value, &event); err != nil {
			log.Printf("Invalid inventory event JSON; discarding message: %v", err)
			if err := reader.CommitMessages(ctx, message); err != nil {
				return fmt.Errorf("error committing invalid inventory event: %w", err)
			}
			continue
		}

		if event.Status != "APPROVED" && event.Status != "REJECTED" {
			log.Printf("Invalid inventory status %q for %s; discarding message", event.Status, event.OrderId)
			if err := reader.CommitMessages(ctx, message); err != nil {
				return fmt.Errorf("error committing invalid inventory event: %w", err)
			}
			continue
		}

		if !strings.HasPrefix(event.OrderId, "ORD-") {
			log.Printf("Invalid order ID %q in inventory event; discarding message", event.OrderId)
			if err := reader.CommitMessages(ctx, message); err != nil {
				return fmt.Errorf("error committing invalid inventory event: %w", err)
			}
			continue
		}
		orderID, err := strconv.ParseUint(strings.TrimPrefix(event.OrderId, "ORD-"), 10, 64)
		if err != nil || orderID == 0 {
			log.Printf("Invalid order ID %q in inventory event; discarding message", event.OrderId)
			if err := reader.CommitMessages(ctx, message); err != nil {
				return fmt.Errorf("error committing invalid inventory event: %w", err)
			}
			continue
		}

		result := db.WithContext(ctx).Model(&Order{}).Where("id = ?", orderID).Update("status", event.Status)
		if result.Error != nil {
			return fmt.Errorf("error updating order %s status: %w", event.OrderId, result.Error)
		}
		if result.RowsAffected == 0 {
			log.Printf("No order found for inventory event %s; discarding message", event.OrderId)
		} else {
			log.Printf("Order %s status updated to %s", event.OrderId, event.Status)
		}

		if err := reader.CommitMessages(ctx, message); err != nil {
			return fmt.Errorf("error committing inventory event for %s: %w", event.OrderId, err)
		}
	}
}

func (s *OrderServer) CreateOrder(ctx context.Context, req *pb.CreateOrderRequest) (*pb.CreateOrderResponse, error) {
	idempotencyKey, err := getIdempotencyKey(ctx)
	if err != nil {
		return nil, err
	}
	if err := validateCreateOrder(req, idempotencyKey); err != nil {
		return nil, err
	}

	order := Order{}

	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing Order
		err := tx.First(&existing, "idempotency_key = ?", idempotencyKey).Error
		if err == nil {
			if !sameOrderRequest(existing, req) {
				return errIdempotencyConflict
			}
			order = existing
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return fmt.Errorf("check idempotency key: %w", err)
		}

		order = Order{
			CustomerID:     req.CustomerId,
			ProductID:      req.ProductId,
			Quantity:       req.Quantity,
			Price:          req.Price,
			Status:         orderPending,
			IdempotencyKey: idempotencyKey,
		}
		if err := tx.Create(&order).Error; err != nil {
			return fmt.Errorf("save order: %w", err)
		}

		orderID := fmt.Sprintf("ORD-%d", order.ID)
		payload, err := json.Marshal(OrderCreatedEvent{
			OrderId:   orderID,
			ProductId: order.ProductID,
			Quantity:  order.Quantity,
			Status:    order.Status,
		})
		if err != nil {
			return fmt.Errorf("serialize order event: %w", err)
		}

		outboxMessage := OutboxMessage{
			EventType:     orderEventType,
			AggregateID:   orderID,
			Payload:       string(payload),
			CreatedAt:     time.Now().UTC(),
			NextAttemptAt: time.Now().UTC(),
		}
		if err := tx.Create(&outboxMessage).Error; err != nil {
			return fmt.Errorf("save order event to outbox: %w", err)
		}
		return nil
	})
	if errors.Is(err, errIdempotencyConflict) {
		return nil, status.Error(codes.AlreadyExists, "idempotency key was already used with a different order")
	}
	if err != nil {
		var existing Order
		lookupErr := s.db.WithContext(ctx).First(&existing, "idempotency_key = ?", idempotencyKey).Error
		if lookupErr == nil {
			if sameOrderRequest(existing, req) {
				order = existing
				err = nil
			} else {
				return nil, status.Error(codes.AlreadyExists, "idempotency key was already used with a different order")
			}
		} else if !errors.Is(lookupErr, gorm.ErrRecordNotFound) {
			return nil, fmt.Errorf("create order: %w; check idempotency key: %v", err, lookupErr)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("create order: %w", err)
	}

	orderID := fmt.Sprintf("ORD-%d", order.ID)
	log.Printf("Order %s saved with an outbox event", orderID)

	return &pb.CreateOrderResponse{
		OrderId: orderID,
		Status:  order.Status,
	}, nil
}

func getIdempotencyKey(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", status.Error(codes.InvalidArgument, "idempotency-key metadata is required")
	}
	keys := md.Get(idempotencyHeader)
	if len(keys) != 1 {
		return "", status.Error(codes.InvalidArgument, "exactly one idempotency-key metadata value is required")
	}
	return keys[0], nil
}

func validateCreateOrder(req *pb.CreateOrderRequest, idempotencyKey string) error {
	if req == nil {
		return status.Error(codes.InvalidArgument, "request is required")
	}
	if strings.TrimSpace(idempotencyKey) == "" || idempotencyKey != strings.TrimSpace(idempotencyKey) || len(idempotencyKey) > 128 {
		return status.Error(codes.InvalidArgument, "idempotency-key must contain 1 to 128 non-whitespace bytes")
	}
	if strings.TrimSpace(req.CustomerId) == "" || req.CustomerId != strings.TrimSpace(req.CustomerId) || len(req.CustomerId) > 128 {
		return status.Error(codes.InvalidArgument, "customer_id must contain 1 to 128 bytes")
	}
	if strings.TrimSpace(req.ProductId) == "" || req.ProductId != strings.TrimSpace(req.ProductId) || len(req.ProductId) > 128 {
		return status.Error(codes.InvalidArgument, "product_id must contain 1 to 128 bytes")
	}
	if req.Quantity <= 0 {
		return status.Error(codes.InvalidArgument, "quantity must be positive")
	}
	if math.IsNaN(req.Price) || math.IsInf(req.Price, 0) || req.Price < 0 {
		return status.Error(codes.InvalidArgument, "price must be a finite, non-negative number")
	}
	return nil
}

func sameOrderRequest(order Order, req *pb.CreateOrderRequest) bool {
	return order.CustomerID == req.CustomerId &&
		order.ProductID == req.ProductId &&
		order.Quantity == req.Quantity &&
		order.Price == req.Price
}

func kafkaBrokers() ([]string, error) {
	value := os.Getenv("KAFKA_BROKERS")
	if value == "" {
		value = "127.0.0.1:9092"
	}
	var brokers []string
	for _, broker := range strings.Split(value, ",") {
		broker = strings.TrimSpace(broker)
		if broker == "" {
			return nil, fmt.Errorf("KAFKA_BROKERS contains an empty broker address")
		}
		brokers = append(brokers, broker)
	}
	return brokers, nil
}

func publishOutboxMessage(ctx context.Context, db *gorm.DB, writer *kafka.Writer, message OutboxMessage) error {
	if message.EventType != orderEventType {
		return fmt.Errorf("unsupported outbox event type %q", message.EventType)
	}
	if err := writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(message.AggregateID),
		Value: []byte(message.Payload),
	}); err != nil {
		delay := time.Second * time.Duration(1<<min(message.Attempts, 6))
		if delay > time.Minute {
			delay = time.Minute
		}
		nextAttempt := time.Now().UTC().Add(delay)
		updateErr := db.WithContext(ctx).Model(&OutboxMessage{}).Where("id = ?", message.ID).Updates(map[string]any{
			"locked_until":    nil,
			"next_attempt_at": nextAttempt,
			"last_error":      err.Error(),
		}).Error
		if updateErr != nil {
			return fmt.Errorf("publish outbox message: %w; record retry: %v", err, updateErr)
		}
		return fmt.Errorf("publish outbox message: %w", err)
	}

	now := time.Now().UTC()
	if err := db.WithContext(ctx).Model(&OutboxMessage{}).Where("id = ?", message.ID).Updates(map[string]any{
		"published_at":    now,
		"locked_until":    nil,
		"last_error":      "",
		"next_attempt_at": now,
	}).Error; err != nil {
		return fmt.Errorf("mark outbox message %d as published: %w", message.ID, err)
	}
	return nil
}

func claimOutboxMessage(ctx context.Context, db *gorm.DB) (*OutboxMessage, error) {
	var message OutboxMessage
	now := time.Now().UTC()
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("published_at IS NULL AND next_attempt_at <= ? AND (locked_until IS NULL OR locked_until <= ?)", now, now).
			Order("id").
			Limit(1).
			Find(&message)
		if result.Error != nil {
			return fmt.Errorf("select outbox message: %w", result.Error)
		}
		if result.RowsAffected == 0 {
			return nil
		}

		lockedUntil := now.Add(outboxLease)
		if err := tx.Model(&message).Updates(map[string]any{
			"locked_until": lockedUntil,
			"attempts":     gorm.Expr("attempts + 1"),
		}).Error; err != nil {
			return fmt.Errorf("claim outbox message %d: %w", message.ID, err)
		}
		message.LockedUntil = &lockedUntil
		message.Attempts++
		return nil
	})
	if err != nil {
		return nil, err
	}
	if message.ID == 0 {
		return nil, nil
	}
	return &message, nil
}

func runOutboxPublisher(ctx context.Context, db *gorm.DB, writer *kafka.Writer) {
	ticker := time.NewTicker(outboxPollInterval)
	defer ticker.Stop()

	for {
		message, err := claimOutboxMessage(ctx, db)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("Claim outbox message: %v", err)
		} else if message != nil {
			publishCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := publishOutboxMessage(publishCtx, db, writer, *message)
			cancel()
			if err != nil {
				log.Printf("Publish outbox message %d: %v", message.ID, err)
			}
			continue
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL must be set to connect to PostgreSQL")
	}

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("access PostgreSQL connection: %w", err)
	}
	defer sqlDB.Close()

	if err := db.AutoMigrate(&Order{}, &OutboxMessage{}); err != nil {
		return fmt.Errorf("migrate database: %w", err)
	}
	log.Println("Connected to PostgreSQL; database migration completed.")

	brokers, err := kafkaBrokers()
	if err != nil {
		return err
	}
	kw := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        "orders",
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireAll,
		WriteTimeout: 10 * time.Second,
	}
	defer kw.Close()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		runOutboxPublisher(ctx, db, kw)
	}()
	go func() {
		defer workers.Done()
		for {
			if err := consumeInventoryEvents(ctx, db, brokers); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("Inventory event consumer stopped: %v; retrying in one second", err)
			}

			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()

	grpcAddr := os.Getenv("GRPC_ADDR")
	if grpcAddr == "" {
		grpcAddr = "127.0.0.1:50051"
	}
	listener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		cancel()
		workers.Wait()
		return fmt.Errorf("listen for gRPC on %s: %w", grpcAddr, err)
	}

	grpcServer := grpc.NewServer()
	orderServer := &OrderServer{
		db: db,
	}
	pb.RegisterOrderAPIServer(grpcServer, orderServer)

	httpMux := http.NewServeMux()
	httpMux.HandleFunc("GET /orders/{orderID}", orderServer.getOrderStatus)
	httpMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	httpMux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := sqlDB.PingContext(r.Context()); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	httpAddr := os.Getenv("HTTP_ADDR")
	if httpAddr == "" {
		httpAddr = "127.0.0.1:8080"
	}
	httpListener, err := net.Listen("tcp", httpAddr)
	if err != nil {
		cancel()
		_ = listener.Close()
		workers.Wait()
		return fmt.Errorf("listen for HTTP on %s: %w", httpAddr, err)
	}
	httpServer := &http.Server{Handler: httpMux, ReadHeaderTimeout: 5 * time.Second}
	serverErrors := make(chan error, 2)
	go func() {
		if err := httpServer.Serve(httpListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrors <- fmt.Errorf("HTTP server: %w", err)
		}
	}()
	go func() {
		if err := grpcServer.Serve(listener); err != nil {
			serverErrors <- fmt.Errorf("gRPC server: %w", err)
		}
	}()

	log.Printf("Order service started (gRPC %s, HTTP %s)", grpcAddr, httpAddr)
	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-serverErrors:
	}

	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		_ = httpServer.Close()
		if runErr == nil {
			runErr = fmt.Errorf("shut down HTTP server: %w", err)
		}
	}
	grpcStopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(grpcStopped)
	}()
	select {
	case <-grpcStopped:
	case <-shutdownCtx.Done():
		grpcServer.Stop()
	}
	workers.Wait()
	if runErr != nil {
		return runErr
	}
	return nil
}
