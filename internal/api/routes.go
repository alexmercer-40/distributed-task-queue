package api

import (
	"io/fs"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
)

func SetupRoutes(handler *Handler) *chi.Mux {
	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Compress(5))
	r.Use(middleware.Timeout(30 * time.Second))

	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   []string{"*"},
		AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type"},
		ExposedHeaders:   []string{"Link"},
		AllowCredentials: false,
		MaxAge:           300,
	}))

	r.Get("/", handler.RootHandler)
	r.Get("/ws", handler.HandleWS)

	// Serve React dashboard from web/dist if it exists
	if distDir, err := os.Stat("web/dist"); err == nil && distDir.IsDir() {
		dashboardFS := http.Dir("web/dist")
		fileServer := http.FileServer(dashboardFS)

		r.Get("/dashboard", func(w http.ResponseWriter, r *http.Request) {
			http.ServeFile(w, r, "web/dist/index.html")
		})
		r.Get("/dashboard/*", func(w http.ResponseWriter, r *http.Request) {
			// Strip /dashboard prefix and try to serve the file; fall back to index.html for SPA routes
			path := strings.TrimPrefix(r.URL.Path, "/dashboard")
			if path == "" || path == "/" {
				http.ServeFile(w, r, "web/dist/index.html")
				return
			}
			// Check if the file exists
			if f, err := fs.Stat(os.DirFS("web/dist"), strings.TrimPrefix(path, "/")); err == nil && !f.IsDir() {
				r.URL.Path = path
				fileServer.ServeHTTP(w, r)
				return
			}
			// SPA fallback
			http.ServeFile(w, r, "web/dist/index.html")
		})
	}

	r.Route("/api", func(r chi.Router) {
		r.Get("/health", handler.Health)

		r.Route("/jobs", func(r chi.Router) {
			r.Post("/", handler.CreateJob)
			r.Get("/", handler.ListJobs)
			r.Get("/{id}", handler.GetJob)
			r.Delete("/{id}", handler.CancelJob)
			r.Post("/{id}/retry", handler.RetryJob)
		})

		r.Get("/stats", handler.GetStats)
		r.Get("/task-types", handler.ListTaskTypes)

		// Batch
		r.Post("/batch", handler.CreateBatch)
		r.Get("/batch/{id}", handler.GetBatch)

		// Workflows
		r.Post("/workflows", handler.CreateWorkflow)
		r.Get("/workflows", handler.ListWorkflows)
		r.Get("/workflows/{id}", handler.GetWorkflow)

		// Cron
		r.Post("/cron", handler.CreateCron)
		r.Get("/cron", handler.ListCrons)
		r.Get("/cron/{id}", handler.GetCron)
		r.Post("/cron/{id}/toggle", handler.ToggleCron)
		r.Delete("/cron/{id}", handler.DeleteCron)

		// Rate Limits
		r.Post("/rate-limits", handler.SetRateLimit)
		r.Get("/rate-limits", handler.GetRateLimits)
	})

	return r
}

func (h *Handler) RootHandler(w http.ResponseWriter, r *http.Request) {
	html := `<!DOCTYPE html>
<html>
<head>
	<title>Task Queue Service</title>
	<style>
		body { font-family: system-ui; max-width: 900px; margin: 50px auto; padding: 20px; background: #0f172a; color: #e2e8f0; }
		h1 { color: #38bdf8; }
		h2 { color: #7dd3fc; margin-top: 30px; }
		code { background: #1e293b; padding: 2px 8px; border-radius: 4px; color: #fbbf24; }
		pre { background: #1e293b; padding: 15px; border-radius: 8px; overflow-x: auto; }
		.endpoint { background: #1e293b; padding: 15px; margin: 10px 0; border-radius: 8px; border-left: 4px solid #38bdf8; }
		.method { display: inline-block; padding: 4px 8px; background: #0ea5e9; color: white; border-radius: 4px; font-size: 12px; font-weight: bold; }
		.method-post { background: #22c55e; }
		.method-delete { background: #ef4444; }
		.status { display: inline-block; padding: 4px 12px; background: #22c55e; color: white; border-radius: 12px; font-size: 12px; }
	</style>
</head>
<body>
	<h1>Task Queue Service</h1>
	<p><span class="status">ONLINE</span></p>
	<p>Distributed task queue with workflows, cron scheduling, batch processing, rate limiting, and real-time dashboard.</p>
	
	<h2>Core</h2>
	<div class="endpoint"><span class="method method-post">POST</span> <code>/api/jobs</code> - Submit job</div>
	<div class="endpoint"><span class="method">GET</span> <code>/api/jobs/{id}</code> - Get job</div>
	<div class="endpoint"><span class="method">GET</span> <code>/api/jobs?status=queued&limit=50</code> - List jobs</div>
	<div class="endpoint"><span class="method method-post">POST</span> <code>/api/jobs/{id}/retry</code> - Retry failed job</div>
	<div class="endpoint"><span class="method method-delete">DELETE</span> <code>/api/jobs/{id}</code> - Cancel job</div>
	<div class="endpoint"><span class="method">GET</span> <code>/api/stats</code> - Queue statistics</div>
	<div class="endpoint"><span class="method">GET</span> <code>/api/task-types</code> - Available task types</div>
	<div class="endpoint"><span class="method">GET</span> <code>/api/health</code> - Health check</div>
	
	<h2>Batch</h2>
	<div class="endpoint"><span class="method method-post">POST</span> <code>/api/batch</code> - Submit batch of jobs</div>
	<div class="endpoint"><span class="method">GET</span> <code>/api/batch/{id}</code> - Get batch status</div>
	
	<h2>Workflows</h2>
	<div class="endpoint"><span class="method method-post">POST</span> <code>/api/workflows</code> - Create workflow (DAG)</div>
	<div class="endpoint"><span class="method">GET</span> <code>/api/workflows</code> - List workflows</div>
	<div class="endpoint"><span class="method">GET</span> <code>/api/workflows/{id}</code> - Get workflow status</div>
	
	<h2>Cron Scheduling</h2>
	<div class="endpoint"><span class="method method-post">POST</span> <code>/api/cron</code> - Create cron job</div>
	<div class="endpoint"><span class="method">GET</span> <code>/api/cron</code> - List cron jobs</div>
	<div class="endpoint"><span class="method method-post">POST</span> <code>/api/cron/{id}/toggle</code> - Enable/disable</div>
	<div class="endpoint"><span class="method method-delete">DELETE</span> <code>/api/cron/{id}</code> - Delete cron job</div>
	
	<h2>Rate Limiting</h2>
	<div class="endpoint"><span class="method method-post">POST</span> <code>/api/rate-limits</code> - Set rate limit</div>
	<div class="endpoint"><span class="method">GET</span> <code>/api/rate-limits</code> - Get rate limits</div>
	
	<h2>WebSocket</h2>
	<div class="endpoint"><span class="method">WS</span> <code>/ws</code> - Real-time job updates</div>
</body>
</html>`
	w.Header().Set("Content-Type", "text/html")
	w.Write([]byte(html))
}
