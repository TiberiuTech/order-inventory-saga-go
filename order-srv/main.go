package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"

	pb "amazon-saga-go/pb"

	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
)

type OrderCreatedEvent struct {
	OrderId   string `json:"order_id"`
	ProductId string `json:"product_id"`
	Quantity  int32  `json:"quantity"`
	Status    string `json:"status"`
}

type OrderServer struct {
	pb.UnimplementedOrderAPIServer
	kafkaWriter *kafka.Writer
}

func (s *OrderServer) CreateOrder(ctx context.Context, req *pb.CreateOrderRequest) (*pb.CreateOrderResponse, error) {
	log.Printf("Received order - Product: %s | Quantity: %d", req.ProductId, req.Quantity)

	orderId := "ORD-12345"

	event := OrderCreatedEvent{
		OrderId:   orderId,
		ProductId: req.ProductId,
		Quantity:  req.Quantity,
		Status:    "PENDING",
	}

	eventBytes, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("error serializing event: %v", err)
	}

	err = s.kafkaWriter.WriteMessages(ctx,
		kafka.Message{
			Key:   []byte(orderId),
			Value: eventBytes,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("error sending to Kafka: %v", err)
	}

	log.Printf("OrderCreated event successfully sent to Kafka!")

	return &pb.CreateOrderResponse{
		OrderId: orderId,
		Status:  "PENDING",
	}, nil
}

func main() {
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
	})

	fmt.Println("Order Service (Kafka Producer) started on port 50051...")
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Error starting gRPC server: %v", err)
	}
}
