package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	pb "amazon-saga-go/pb"

	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type Order struct {
	gorm.Model
	CustomerID string
	ProductID  string
	Quantity   int32
	Price      float64
	Status     string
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
	kafkaWriter *kafka.Writer
	db          *gorm.DB
}

func consumeInventoryEvents(ctx context.Context, db *gorm.DB) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"127.0.0.1:9092"},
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
	log.Printf("Received order - Product: %s | Quantity: %d", req.ProductId, req.Quantity)

	order := Order{
		CustomerID: req.CustomerId,
		ProductID:  req.ProductId,
		Quantity:   req.Quantity,
		Price:      req.Price,
		Status:     "PENDING",
	}
	if err := s.db.WithContext(ctx).Create(&order).Error; err != nil {
		return nil, fmt.Errorf("error saving order to database: %w", err)
	}

	orderId := fmt.Sprintf("ORD-%d", order.ID)

	event := OrderCreatedEvent{
		OrderId:   orderId,
		ProductId: order.ProductID,
		Quantity:  order.Quantity,
		Status:    order.Status,
	}

	eventBytes, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("error serializing event: %w", err)
	}

	err = s.kafkaWriter.WriteMessages(ctx,
		kafka.Message{
			Key:   []byte(orderId),
			Value: eventBytes,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("error sending to Kafka: %w", err)
	}

	log.Printf("OrderCreated event successfully sent to Kafka!")

	return &pb.CreateOrderResponse{
		OrderId: orderId,
		Status:  order.Status,
	}, nil
}

func main() {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Fatal("DATABASE_URL must be set to connect to PostgreSQL")
	}

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		log.Fatalf("Error connecting to PostgreSQL: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		log.Fatalf("Error accessing PostgreSQL connection: %v", err)
	}
	defer sqlDB.Close()

	if err := db.AutoMigrate(&Order{}); err != nil {
		log.Fatalf("Error migrating database: %v", err)
	}
	log.Println("Connected to PostgreSQL; database migration completed.")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for {
			if err := consumeInventoryEvents(ctx, db); err != nil {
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

	kw := &kafka.Writer{
		Addr:     kafka.TCP("127.0.0.1:9092"),
		Topic:    "orders",
		Balancer: &kafka.LeastBytes{},
	}
	defer kw.Close()

	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Error opening port: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterOrderAPIServer(grpcServer, &OrderServer{
		kafkaWriter: kw,
		db:          db,
	})

	fmt.Println("Order Service (PostgreSQL and Kafka) started on port 50051...")
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Error starting gRPC server: %v", err)
	}
}
