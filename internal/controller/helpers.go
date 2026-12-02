package controller

import (
	"time"

	"skiagent/internal/types"
)

func nanoTime(n int64) time.Time { return time.Unix(0, n) }

func zeroResources() types.Resources { return types.Resources{} }
