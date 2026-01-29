package rest

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"pulse/internal/storage"
)

type Handler struct {
	store  *storage.RedisStore
	logger *slog.Logger
}

func NewHandler(store *storage.RedisStore, logger *slog.Logger) *Handler {
	return &Handler{
		store:  store,
		logger: logger,
	}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /stats", h.GetAllStats)
	mux.HandleFunc("GET /stats/{id}", h.GetSingleStats)
	mux.HandleFunc("GET /health", h.HealthCheck)
}

func (h *Handler) GetSingleStats(w http.ResponseWriter, r *http.Request) {
	deviceID := r.PathValue("id")

	if deviceID == "" {
		http.Error(w, "missing device ID", http.StatusBadRequest)
		return
	}

	count, err := h.store.GetCount(r.Context(), deviceID)
	if err != nil {
		h.logger.Error("failed to fetch stats", "device_id", deviceID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"device_id":    deviceID,
		"total_events": count,
	})
}

func (h *Handler) GetAllStats(w http.ResponseWriter, r *http.Request) {
	stats, err := h.store.GetAllCounts(r.Context())
	if err != nil {
		h.logger.Error("failed to fetch all stats", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"total_devices": len(stats),
		"devices":       stats,
	})
}

func (h *Handler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}
