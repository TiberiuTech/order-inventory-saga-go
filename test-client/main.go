package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	pb "amazon-saga-go/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	customerID := flag.String("customer", "customer-1", "customer ID")
	productID := flag.String("product", "product-1", "product ID")
	quantity := flag.Int("quantity", 1, "order quantity")
	price := flag.Float64("price", 10, "price per item")
	flag.Parse()

	if *quantity < 1 || int64(*quantity) > 2147483647 {
		log.Fatal("quantity must be between 1 and 2147483647")
	}

	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Error connecting to order service: %v", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	response, err := pb.NewOrderAPIClient(conn).CreateOrder(ctx, &pb.CreateOrderRequest{
		CustomerId: *customerID,
		ProductId:  *productID,
		Quantity:   int32(*quantity),
		Price:      *price,
	})
	if err != nil {
		log.Fatalf("Error creating order: %v", err)
	}

	fmt.Printf("Order created: ID=%s Status=%s\n", response.OrderId, response.Status)
}
