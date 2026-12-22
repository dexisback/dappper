//GET /inventory/{productID}

package inventory

import (
	"encoding/json"
	"net/http"

	"github.com/dexisback/dappper/internal/dapper/instrumentation"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

type Server struct {
	onSpan func(*trace.Span)
}

func NewServer(onSpan func(*trace.Span)) *Server {
	return &Server{
		onSpan: onSpan,
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /inventory/{productID}", s.handleInventory)

	middleware := &instrumentation.TracingMiddleware{
		OnSpan: s.onSpan,
	}

	return middleware.Middleware(mux)
}

func (s *Server) handleInventory(w http.ResponseWriter, r *http.Request) {
	productID := r.PathValue("productID")

	quantity, exists := stock[productID]
	if !exists {
		http.Error(w, "product not found", http.StatusNotFound)
		return
	}

	response := struct {
		ProductID string `json:"product_id"`
		Quantity  int    `json:"quantity"`
	}{
		ProductID: productID,
		Quantity:  quantity,
	}

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(response); err != nil {
		return
	}
}
