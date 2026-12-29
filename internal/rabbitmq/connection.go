// Package rabbitmq 封装 RabbitMQ 连接与基础拓扑操作。
package rabbitmq

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/HeRedBo/go-mq-consumer/internal/config"
)

const dialTimeout = 5 * time.Second

// Connect 根据配置建立 RabbitMQ 连接。
// 用户名和密码由 net/url 负责转义，Vhost 通过 amqp.Config 传入；连接错误不包含密码。
func Connect(cfg config.RabbitMQConfig) (*amqp.Connection, error) {
	hostPort := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	uri := url.URL{
		Scheme: "amqp",
		User:   url.UserPassword(cfg.Username, cfg.Password),
		Host:   hostPort,
	}

	conn, err := amqp.DialConfig(uri.String(), amqp.Config{
		Vhost: cfg.VHost,
		Dial:  amqp.DefaultDial(dialTimeout),
	})
	if err != nil {
		return nil, fmt.Errorf("connect rabbitmq %s: %w", hostPort, err)
	}
	return conn, nil
}
