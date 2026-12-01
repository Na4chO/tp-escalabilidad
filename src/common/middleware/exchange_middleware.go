package middleware

import (
	"errors"
	"fmt"
	"sync/atomic"

	amqp "github.com/rabbitmq/amqp091-go"
)

type ExchangeMiddleware struct {
	conn        *amqp.Connection
	channel     *amqp.Channel
	queue       *amqp.Queue
	exchange    string
	topics      []string
	isConsuming atomic.Bool
}

func NewExchangeMiddleware(exchange string, keys []string, connectionSettings ConnSettings, queueName string) (Router, error) {
	conn, err := amqp.Dial(fmt.Sprintf("amqp://%s:%d", connectionSettings.Hostname, connectionSettings.Port))
	if err != nil {
		return nil, err
	}

	channel, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	if err := channel.Qos(prefetchCount, 0, false); err != nil {
		_ = conn.Close()
		_ = channel.Close()
		return nil, err
	}

	if err := channel.Confirm(false); err != nil {
		_ = conn.Close()
		_ = channel.Close()
		return nil, err
	}

	err = exchangeDeclare(exchange, channel)
	if err != nil {
		_ = conn.Close()
		_ = channel.Close()
		return nil, err
	}

	em := &ExchangeMiddleware{
		conn:     conn,
		channel:  channel,
		queue:    nil,
		exchange: exchange,
		topics:   keys,
	}

	if queueName != "" {
		if err := em.DeclareBoundQueue(queueName, keys...); err != nil {
			_ = conn.Close()
			_ = channel.Close()
			return nil, err
		}
		em.queue = &amqp.Queue{Name: queueName}
	}
	return em, nil
}

func (em *ExchangeMiddleware) DeclareBoundQueue(queueName string, keys ...string) error {
	queue, err := queueDeclare(queueName, em.channel)
	if err != nil {
		return ErrMessageMiddlewareMessage
	}
	return bindQueueToTopics(&queue, em.channel, em.exchange, keys)
}

func (em *ExchangeMiddleware) StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error {
	defer func() { em.isConsuming.Store(false) }()
	em.isConsuming.Store(true)

	msgs, err := em.consume()
	if err != nil {
		return err
	}

	for d := range msgs {
		msg := Message{Body: string(d.Body)}
		ack := func() { _ = d.Ack(false) }
		// a failed message goes back to the queue to be retried
		nack := func() { _ = d.Nack(false, true) }

		callbackFunc(msg, ack, nack)
	}

	if em.conn.IsClosed() {
		return ErrMessageMiddlewareDisconnected
	}
	return nil
}

func (em *ExchangeMiddleware) StopConsuming() error {
	if !em.isConsuming.Load() {
		return nil
	}

	if err := em.channel.Cancel(em.consumerTag(), false); err != nil {
		if em.isDisconnectedErr(err) {
			return ErrMessageMiddlewareDisconnected
		}
		return ErrMessageMiddlewareMessage
	}

	return nil
}

func (em *ExchangeMiddleware) Send(msg Message) error {
	for _, topic := range em.topics {
		err := em.publish(msg, topic)
		if err != nil {
			return err
		}
	}
	return nil
}

func (em *ExchangeMiddleware) SendTo(topic string, msg Message) error {
	return em.publish(msg, topic)
}

func (em *ExchangeMiddleware) Close() error {
	var closeErr error

	if err := em.channel.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		closeErr = err
	}
	if err := em.conn.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		closeErr = err
	}

	if closeErr != nil {
		return ErrMessageMiddlewareClose
	}

	return nil
}

func (em *ExchangeMiddleware) isDisconnectedErr(err error) bool {
	return em.conn.IsClosed() || errors.Is(err, amqp.ErrClosed)
}

func (em *ExchangeMiddleware) consumerTag() string {
	return em.exchange
}

func bindQueueToTopics(queue *amqp.Queue, channel *amqp.Channel, exchange string, topics []string) error {
	for _, topic := range topics {
		if channel.QueueBind(
			queue.Name,
			topic,
			exchange,
			false,
			nil,
		) != nil {
			return ErrMessageMiddlewareMessage
		}
	}
	return nil
}

func (em *ExchangeMiddleware) publish(msg Message, topic string) error {
	confirmation, err := em.channel.PublishWithDeferredConfirm(
		em.exchange,
		topic,
		false,
		false,
		amqp.Publishing{
			Body: []byte(msg.Body),
		},
	)
	if err != nil {
		if em.isDisconnectedErr(err) {
			return ErrMessageMiddlewareDisconnected
		}
		return ErrMessageMiddlewareMessage
	}

	// The channel is in confirm mode: once rabbit confirms it has the message, it is not lost if the node crashes
	if !confirmation.Wait() {
		return ErrMessageMiddlewareMessage
	}
	return nil
}

func (em *ExchangeMiddleware) consume() (<-chan amqp.Delivery, error) {
	if em.queue == nil {
		return nil, ErrMessageMiddlewareNoQueue
	}
	msgs, err := em.channel.Consume(
		em.queue.Name,
		em.consumerTag(),
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		if em.isDisconnectedErr(err) {
			return nil, ErrMessageMiddlewareDisconnected
		}
		return nil, ErrMessageMiddlewareMessage
	}
	return msgs, nil
}

func exchangeDeclare(exchange string, channel *amqp.Channel) error {
	return channel.ExchangeDeclare(
		exchange,
		"topic",
		true,
		false,
		false,
		false,
		nil,
	)
}
