package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	inventoryApproved = "APPROVED"
	inventoryRejected = "REJECTED"
	defaultProductID  = "product-1"
	defaultStock      = int64(10)
)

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

type InventoryProduct struct {
	ProductID string `gorm:"primaryKey"`
	Stock     int64
}

type InventoryDecision struct {
	OrderID   string `gorm:"primaryKey"`
	ProductID string
	Quantity  int32
	Status    string
}

func processOrder(ctx context.Context, db *gorm.DB, event OrderCreatedEvent) (string, error) {
	var decision InventoryDecision
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		err := tx.First(&decision, "order_id = ?", event.OrderId).Error
		if err == nil {
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return fmt.Errorf("error checking existing decision for %s: %w", event.OrderId, err)
		}

		status := inventoryRejected
		if event.ProductId != "" && event.Quantity > 0 {
			result := tx.Model(&InventoryProduct{}).
				Where("product_id = ? AND stock >= ?", event.ProductId, event.Quantity).
				UpdateColumn("stock", gorm.Expr("stock - ?", event.Quantity))
			if result.Error != nil {
				return fmt.Errorf("error reserving stock for %s: %w", event.OrderId, result.Error)
			}
			if result.RowsAffected > 0 {
				status = inventoryApproved
			}
		}

		decision = InventoryDecision{
			OrderID:   event.OrderId,
			ProductID: event.ProductId,
			Quantity:  event.Quantity,
			Status:    status,
		}
		if err := tx.Create(&decision).Error; err != nil {
			return fmt.Errorf("error saving inventory decision for %s: %w", event.OrderId, err)
		}
		return nil
	})
	if err != nil {
		var existing InventoryDecision
		lookupErr := db.WithContext(ctx).First(&existing, "order_id = ?", event.OrderId).Error
		if lookupErr == nil {
			return existing.Status, nil
		}
		if !errors.Is(lookupErr, gorm.ErrRecordNotFound) {
			return "", fmt.Errorf("%w; error checking saved decision: %v", err, lookupErr)
		}
		return "", err
	}

	return decision.Status, nil
}

func initialStock() (int64, error) {
	value := os.Getenv("INITIAL_PRODUCT_STOCK")
	if value == "" {
		return defaultStock, nil
	}

	stock, err := strconv.ParseInt(value, 10, 64)
	if err != nil || stock < 0 {
		return 0, fmt.Errorf("INITIAL_PRODUCT_STOCK must be a non-negative integer")
	}
	return stock, nil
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

func processOrderMessage(ctx context.Context, db *gorm.DB, reader *kafka.Reader, writer *kafka.Writer, message kafka.Message) error {
	var event OrderCreatedEvent
	if err := json.Unmarshal(message.Value, &event); err != nil {
		log.Printf("Invalid order event JSON; discarding message: %v", err)
		if err := reader.CommitMessages(ctx, message); err != nil {
			return fmt.Errorf("commit invalid message: %w", err)
		}
		return nil
	}

	orderIDText := strings.TrimPrefix(event.OrderId, "ORD-")
	orderID, err := strconv.ParseUint(orderIDText, 10, 64)
	if !strings.HasPrefix(event.OrderId, "ORD-") || err != nil || orderID == 0 {
		log.Printf("Invalid order ID %q; discarding message", event.OrderId)
		if err := reader.CommitMessages(ctx, message); err != nil {
			return fmt.Errorf("commit invalid order ID: %w", err)
		}
		return nil
	}

	log.Printf("Processing Order: %s | Product: %s | Quantity: %d", event.OrderId, event.ProductId, event.Quantity)
	status, err := processOrder(ctx, db, event)
	if err != nil {
		return fmt.Errorf("process order %s: %w", event.OrderId, err)
	}

	eventBytes, err := json.Marshal(InventoryProcessedEvent{
		OrderId:   event.OrderId,
		ProductId: event.ProductId,
		Quantity:  event.Quantity,
		Status:    status,
	})
	if err != nil {
		return fmt.Errorf("encode inventory event for %s: %w", event.OrderId, err)
	}
	if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(event.OrderId), Value: eventBytes}); err != nil {
		return fmt.Errorf("publish inventory event for %s: %w", event.OrderId, err)
	}
	if err := reader.CommitMessages(ctx, message); err != nil {
		return fmt.Errorf("commit order event %s: %w", event.OrderId, err)
	}

	log.Printf("Inventory status %q sent for %s", status, event.OrderId)
	return nil
}

func waitToRetry(ctx context.Context) bool {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func kafkaAvailable(ctx context.Context, brokers []string) bool {
	for _, broker := range brokers {
		probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		conn, err := kafka.DialContext(probeCtx, "tcp", broker)
		cancel()
		if err != nil {
			continue
		}
		if err := conn.Close(); err != nil {
			log.Printf("Close Kafka readiness connection: %v", err)
		}
		return true
	}
	return false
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
	stock, err := initialStock()
	if err != nil {
		return err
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

	if err := db.AutoMigrate(&InventoryProduct{}, &InventoryDecision{}); err != nil {
		return fmt.Errorf("migrate inventory database: %w", err)
	}
	if err := db.Clauses(clause.OnConflict{DoNothing: true}).Create(&InventoryProduct{
		ProductID: defaultProductID,
		Stock:     stock,
	}).Error; err != nil {
		return fmt.Errorf("initialize inventory stock: %w", err)
	}
	log.Printf("Inventory ready: %s starts with %d units if not already configured", defaultProductID, stock)

	brokers, err := kafkaBrokers()
	if err != nil {
		return err
	}
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    "orders",
		GroupID:  "inventory-service",
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})
	defer r.Close()

	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        "inventory-events",
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireAll,
		WriteTimeout: 10 * time.Second,
	}
	defer w.Close()

	healthAddr := os.Getenv("HEALTH_ADDR")
	if healthAddr == "" {
		healthAddr = "127.0.0.1:8081"
	}
	healthListener, err := net.Listen("tcp", healthAddr)
	if err != nil {
		return fmt.Errorf("listen for health checks on %s: %w", healthAddr, err)
	}
	healthMux := http.NewServeMux()
	healthMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	healthMux.HandleFunc("GET /readyz", func(w http.ResponseWriter, request *http.Request) {
		if err := sqlDB.PingContext(request.Context()); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		if !kafkaAvailable(request.Context(), brokers) {
			http.Error(w, "Kafka unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	healthServer := &http.Server{Handler: healthMux, ReadHeaderTimeout: 5 * time.Second}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	go func() {
		if err := healthServer.Serve(healthListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("Health server stopped: %v", err)
		}
	}()
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := healthServer.Shutdown(shutdownCtx); err != nil {
			log.Printf("Shut down health server: %v", err)
		}
	}()

	log.Printf("Inventory service started (health %s)", healthAddr)
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("Read order message: %v", err)
			if !waitToRetry(ctx) {
				return nil
			}
			continue
		}
		for {
			if err := processOrderMessage(ctx, db, r, w, m); err == nil {
				break
			} else if ctx.Err() != nil {
				return nil
			} else {
				log.Printf("Process Kafka message at offset %d: %v", m.Offset, err)
				if !waitToRetry(ctx) {
					return nil
				}
			}
		}
	}
}
