package main

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http/httptest"
	"regexp"
	"testing"
	"time"

	pb "amazon-saga-go/pb"
	"github.com/DATA-DOG/go-sqlmock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestGetOrderStatus(t *testing.T) {
	sqlDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create SQL mock: %v", err)
	}
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		_ = sqlDB.Close()
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() {
		mock.ExpectClose()
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet SQL expectations: %v", err)
		}
	})

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT * FROM "orders" WHERE id = $1 AND "orders"."deleted_at" IS NULL ORDER BY "orders"."id" LIMIT $2`)).
		WithArgs(10, 1).
		WillReturnRows(sqlmock.NewRows([]string{
			"id", "created_at", "updated_at", "deleted_at", "customer_id", "product_id", "quantity", "price", "status",
		}).AddRow(10, time.Now(), time.Now(), nil, "customer-1", "product-1", 1, 10.0, "APPROVED"))

	request := httptest.NewRequest("GET", "/orders/ORD-10", nil)
	request.SetPathValue("orderID", "ORD-10")
	response := httptest.NewRecorder()
	(&OrderServer{db: db}).getOrderStatus(response, request)

	if response.Code != 200 {
		t.Fatalf("status code = %d, want 200; response: %s", response.Code, response.Body.String())
	}
	var result struct {
		OrderID string `json:"order_id"`
		Status  string `json:"status"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if result.OrderID != "ORD-10" || result.Status != "APPROVED" {
		t.Fatalf("response = %+v, want order ORD-10 with APPROVED status", result)
	}
}

func TestValidateCreateOrder(t *testing.T) {
	tests := []struct {
		name string
		req  *pb.CreateOrderRequest
		want bool
	}{
		{name: "valid request", req: &pb.CreateOrderRequest{CustomerId: "customer-1", ProductId: "product-1", Quantity: 1, Price: 10}},
		{name: "nil request", want: true},
		{name: "missing customer", req: &pb.CreateOrderRequest{ProductId: "product-1", Quantity: 1}, want: true},
		{name: "missing product", req: &pb.CreateOrderRequest{CustomerId: "customer-1", Quantity: 1}, want: true},
		{name: "padded customer ID", req: &pb.CreateOrderRequest{CustomerId: " customer-1 ", ProductId: "product-1", Quantity: 1}, want: true},
		{name: "zero quantity", req: &pb.CreateOrderRequest{CustomerId: "customer-1", ProductId: "product-1"}, want: true},
		{name: "negative quantity", req: &pb.CreateOrderRequest{CustomerId: "customer-1", ProductId: "product-1", Quantity: -1}, want: true},
		{name: "negative price", req: &pb.CreateOrderRequest{CustomerId: "customer-1", ProductId: "product-1", Quantity: 1, Price: -1}, want: true},
		{name: "infinite price", req: &pb.CreateOrderRequest{CustomerId: "customer-1", ProductId: "product-1", Quantity: 1, Price: math.Inf(1)}, want: true},
		{name: "nan price", req: &pb.CreateOrderRequest{CustomerId: "customer-1", ProductId: "product-1", Quantity: 1, Price: math.NaN()}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCreateOrder(tt.req, "key-1")
			if (err != nil) != tt.want {
				t.Fatalf("validateCreateOrder() error = %v, want error %v", err, tt.want)
			}
		})
	}
	if err := validateCreateOrder(&pb.CreateOrderRequest{CustomerId: "customer-1", ProductId: "product-1", Quantity: 1}, " "); err == nil {
		t.Fatal("validateCreateOrder accepted a blank idempotency key")
	}
}

func TestCreateOrderWritesOrderAndOutboxAtomically(t *testing.T) {
	sqlDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create SQL mock: %v", err)
	}
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		_ = sqlDB.Close()
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() {
		mock.ExpectClose()
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet SQL expectations: %v", err)
		}
	})

	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT \* FROM "orders" WHERE idempotency_key = \$1 AND "orders"\."deleted_at" IS NULL ORDER BY "orders"\."id" LIMIT \$2`).
		WithArgs("key-42", 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at", "updated_at", "deleted_at", "customer_id", "product_id", "quantity", "price", "status", "idempotency_key"}))
	mock.ExpectQuery(`INSERT INTO "orders".*RETURNING "id"`).
		WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), nil, "customer-1", "product-1", int32(2), float64(12.5), orderPending, "key-42").
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(42))
	mock.ExpectQuery(`INSERT INTO "outbox_messages".*RETURNING.*`).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
	mock.ExpectCommit()

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(idempotencyHeader, "key-42"))
	response, err := (&OrderServer{db: db}).CreateOrder(ctx, &pb.CreateOrderRequest{
		CustomerId: "customer-1",
		ProductId:  "product-1",
		Quantity:   2,
		Price:      12.5,
	})
	if err != nil {
		t.Fatalf("CreateOrder() error = %v", err)
	}
	if response.OrderId != "ORD-42" || response.Status != orderPending {
		t.Fatalf("response = %+v, want ORD-42 with PENDING status", response)
	}
}

func TestCreateOrderReturnsExistingOrderForIdempotentRetry(t *testing.T) {
	sqlDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create SQL mock: %v", err)
	}
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		_ = sqlDB.Close()
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() {
		mock.ExpectClose()
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet SQL expectations: %v", err)
		}
	})

	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT \* FROM "orders" WHERE idempotency_key = \$1 AND "orders"\."deleted_at" IS NULL ORDER BY "orders"\."id" LIMIT \$2`).
		WithArgs("key-existing", 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at", "updated_at", "deleted_at", "customer_id", "product_id", "quantity", "price", "status", "idempotency_key"}).
			AddRow(55, time.Now(), time.Now(), nil, "customer-1", "product-1", 1, 5.0, orderPending, "key-existing"))
	mock.ExpectCommit()

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(idempotencyHeader, "key-existing"))
	response, err := (&OrderServer{db: db}).CreateOrder(ctx, &pb.CreateOrderRequest{
		CustomerId: "customer-1",
		ProductId:  "product-1",
		Quantity:   1,
		Price:      5,
	})
	if err != nil {
		t.Fatalf("CreateOrder() retry error = %v", err)
	}
	if response.OrderId != "ORD-55" || response.Status != orderPending {
		t.Fatalf("retry response = %+v, want original order ORD-55", response)
	}
}

func TestCreateOrderRejectsReusedKeyForDifferentRequest(t *testing.T) {
	sqlDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create SQL mock: %v", err)
	}
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		_ = sqlDB.Close()
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() {
		mock.ExpectClose()
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet SQL expectations: %v", err)
		}
	})

	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT \* FROM "orders" WHERE idempotency_key = \$1 AND "orders"\."deleted_at" IS NULL ORDER BY "orders"\."id" LIMIT \$2`).
		WithArgs("key-existing", 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at", "updated_at", "deleted_at", "customer_id", "product_id", "quantity", "price", "status", "idempotency_key"}).
			AddRow(55, time.Now(), time.Now(), nil, "customer-1", "product-1", 1, 5.0, orderPending, "key-existing"))
	mock.ExpectRollback()

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(idempotencyHeader, "key-existing"))
	_, err = (&OrderServer{db: db}).CreateOrder(ctx, &pb.CreateOrderRequest{
		CustomerId: "customer-1",
		ProductId:  "product-1",
		Quantity:   2,
		Price:      5,
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("CreateOrder() error = %v, want AlreadyExists", err)
	}
}

func TestCreateOrderRollsBackWhenOutboxInsertFails(t *testing.T) {
	sqlDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("create SQL mock: %v", err)
	}
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		_ = sqlDB.Close()
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() {
		mock.ExpectClose()
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet SQL expectations: %v", err)
		}
	})

	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT \* FROM "orders" WHERE idempotency_key = \$1 AND "orders"\."deleted_at" IS NULL ORDER BY "orders"\."id" LIMIT \$2`).
		WithArgs("key-43", 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at", "updated_at", "deleted_at", "customer_id", "product_id", "quantity", "price", "status", "idempotency_key"}))
	mock.ExpectQuery(`INSERT INTO "orders".*RETURNING "id"`).
		WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), nil, "customer-1", "product-1", int32(1), float64(5), orderPending, "key-43").
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(43))
	mock.ExpectQuery(`INSERT INTO "outbox_messages".*RETURNING.*`).
		WillReturnError(errors.New("database unavailable"))
	mock.ExpectRollback()
	mock.ExpectQuery(`SELECT \* FROM "orders" WHERE idempotency_key = \$1 AND "orders"\."deleted_at" IS NULL ORDER BY "orders"\."id" LIMIT \$2`).
		WithArgs("key-43", 1).
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at", "updated_at", "deleted_at", "customer_id", "product_id", "quantity", "price", "status", "idempotency_key"}))

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(idempotencyHeader, "key-43"))
	_, err = (&OrderServer{db: db}).CreateOrder(ctx, &pb.CreateOrderRequest{
		CustomerId: "customer-1",
		ProductId:  "product-1",
		Quantity:   1,
		Price:      5,
	})
	if err == nil {
		t.Fatal("CreateOrder() error = nil, want outbox insert failure")
	}
}

func TestGetOrderStatusRejectsInvalidID(t *testing.T) {
	request := httptest.NewRequest("GET", "/orders/invalid", nil)
	request.SetPathValue("orderID", "invalid")
	response := httptest.NewRecorder()
	(&OrderServer{}).getOrderStatus(response, request)

	if response.Code != 400 {
		t.Fatalf("status code = %d, want 400", response.Code)
	}
}
