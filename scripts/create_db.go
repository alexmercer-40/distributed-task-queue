//go:build ignore

package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Connect to default postgres database
	conn, err := pgx.Connect(ctx, "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable")
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close(ctx)

	// Check if taskqueue database exists
	var exists bool
	err = conn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = 'taskqueue')").Scan(&exists)
	if err != nil {
		log.Fatalf("Failed to check database: %v", err)
	}

	if exists {
		fmt.Println("Database 'taskqueue' already exists")
	} else {
		_, err = conn.Exec(ctx, "CREATE DATABASE taskqueue")
		if err != nil {
			log.Fatalf("Failed to create database: %v", err)
		}
		fmt.Println("Database 'taskqueue' created successfully")
	}

	conn.Close(ctx)

	// Now connect to taskqueue database and run schema
	conn2, err := pgx.Connect(ctx, "postgres://postgres:postgres@localhost:5432/taskqueue?sslmode=disable")
	if err != nil {
		log.Fatalf("Failed to connect to taskqueue: %v", err)
	}
	defer conn2.Close(ctx)

	// Read and execute init.sql
	sql, err := os.ReadFile("scripts/init.sql")
	if err != nil {
		log.Fatalf("Failed to read init.sql: %v", err)
	}

	_, err = conn2.Exec(ctx, string(sql))
	if err != nil {
		log.Fatalf("Failed to execute schema: %v", err)
	}

	fmt.Println("Schema created successfully")
	fmt.Println("Ready to run: go run cmd/server/main.go")
}
