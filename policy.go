package dbresolver

import (
	"math/rand"
	"sync/atomic"

	"github.com/ormy-go/ormy"
)

type Policy interface {
	Resolve([]ormy.ConnPool) ormy.ConnPool
}

type PolicyFunc func([]ormy.ConnPool) ormy.ConnPool

func (f PolicyFunc) Resolve(connPools []ormy.ConnPool) ormy.ConnPool {
	return f(connPools)
}

type RandomPolicy struct {
}

func (RandomPolicy) Resolve(connPools []ormy.ConnPool) ormy.ConnPool {
	return connPools[rand.Intn(len(connPools))]
}

func RoundRobinPolicy() Policy {
	var i int
	return PolicyFunc(func(connPools []ormy.ConnPool) ormy.ConnPool {
		i = (i + 1) % len(connPools)
		return connPools[i]
	})
}

func StrictRoundRobinPolicy() Policy {
	var i int64
	return PolicyFunc(func(connPools []ormy.ConnPool) ormy.ConnPool {
		return connPools[int(atomic.AddInt64(&i, 1))%len(connPools)]
	})
}
