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
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	conn, err := pgx.Connect(ctx, "postgres://postgres:postgres@localhost:5432/taskqueue?sslmode=disable")
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close(ctx)

	sql, err := os.ReadFile("scripts/migrate_v2.sql")
	if err != nil {
		log.Fatalf("Failed to read migrate_v2.sql: %v", err)
	}

	_, err = conn.Exec(ctx, string(sql))
	if err != nil {
		log.Fatalf("Migration failed: %v", err)
	}

	fmt.Println("Migration v2 applied successfully!")
	fmt.Println("New tables: batches, workflows, cron_jobs")
	fmt.Println("New columns on jobs: timeout_secs, callback_url, batch_id, workflow_id, parent_job_id")
}
