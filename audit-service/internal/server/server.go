package server

import (
	"github.com/gin-gonic/gin"

	"gopay/audit-service/internal/controller"
)

func NewRouter(audit *controller.AuditController) *gin.Engine {
	router := gin.New()
	router.Use(gin.Recovery())
	router.GET("/healthz/live", audit.Live)
	router.GET("/audit/events", audit.Events)
	router.GET("/audit/dead-letters", audit.DeadLetters)
	return router
}
