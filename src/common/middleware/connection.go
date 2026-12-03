package middleware

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

// connection is what the queue and the exchange middlewares share: a connection with one channel in confirm mode,
// and the consumption of the queue they were created with, if any
type connection struct {
	conn    *amqp.Connection
	channel *amqp.Channel
	queue   string

	// mu makes starting and stopping the consumption atomic: a stop either finds the consumer registered and cancels
	// it, or happens before the consumption starts
	mu        sync.Mutex
	consuming bool
}

func dial(settings ConnSettings) (*connection, error) {
	conn, err := amqp.Dial(fmt.Sprintf("amqp://%s:%d", settings.Hostname, settings.Port))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMessageMiddlewareDisconnected, err)
	}
	c := &connection{conn: conn}

	if c.channel, err = conn.Channel(); err != nil {
		_ = conn.Close()
		return nil, c.wrap(err)
	}
	if err := c.channel.Qos(prefetchCount, 0, false); err != nil {
		_ = c.Close()
		return nil, c.wrap(err)
	}
	if err := c.channel.Confirm(false); err != nil {
		_ = c.Close()
		return nil, c.wrap(err)
	}
	return c, nil
}

func (c *connection) wrap(err error) error {
	if c.conn.IsClosed() || errors.Is(err, amqp.ErrClosed) {
		return fmt.Errorf("%w: %w", ErrMessageMiddlewareDisconnected, err)
	}
	return fmt.Errorf("%w: %w", ErrMessageMiddlewareMessage, err)
}

// declareQueue declares the queue. An exclusive one is deleted by rabbit when this connection closes.
func (c *connection) declareQueue(name string, exclusive bool) error {
	if _, err := c.channel.QueueDeclare(name, false, false, exclusive, false, nil); err != nil {
		return c.wrap(err)
	}
	return nil
}

func (c *connection) StartConsuming(callbackFunc func(msg Message, ack func(), nack func())) error {
	msgs, err := c.consume()
	if err != nil {
		return err
	}
	defer func() {
		c.mu.Lock()
		c.consuming = false
		c.mu.Unlock()
	}()

	for d := range msgs {
		msg := Message{Body: string(d.Body)}
		ack := func() { logSettleErr("ack", d.Ack(false)) }
		// a failed message goes back to the queue to be retried
		nack := func() { logSettleErr("nack", d.Nack(false, true)) }

		callbackFunc(msg, ack, nack)
	}

	if c.conn.IsClosed() || c.channel.IsClosed() {
		return ErrMessageMiddlewareDisconnected
	}
	return nil
}

func (c *connection) consume() (<-chan amqp.Delivery, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.queue == "" {
		return nil, ErrMessageMiddlewareNoQueue
	}
	msgs, err := c.channel.Consume(c.queue, c.queue, false, false, false, false, nil)
	if err != nil {
		return nil, c.wrap(err)
	}
	c.consuming = true
	return msgs, nil
}

func (c *connection) StopConsuming() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.consuming {
		return nil
	}
	if err := c.channel.Cancel(c.queue, false); err != nil {
		return c.wrap(err)
	}
	return nil
}

func (c *connection) publish(exchange string, key string, msg Message) error {
	confirmation, err := c.channel.PublishWithDeferredConfirm(exchange, key, false, false,
		amqp.Publishing{Body: []byte(msg.Body)})
	if err != nil {
		return c.wrap(err)
	}
	// The channel is in confirm mode: once rabbit confirms it has the message, it is not lost if the node crashes
	if !confirmation.Wait() {
		return fmt.Errorf("%w: rabbit did not confirm the message", ErrMessageMiddlewareMessage)
	}
	return nil
}

func (c *connection) Close() error {
	err := errors.Join(ignoreClosed(c.channel.Close()), ignoreClosed(c.conn.Close()))
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMessageMiddlewareClose, err)
	}
	return nil
}

func ignoreClosed(err error) error {
	if errors.Is(err, amqp.ErrClosed) {
		return nil
	}
	return err
}

// logSettleErr logs an ack or nack that failed. Its message is not lost: rabbit delivers it again once the channel
// closes, which is what a closed channel means, so that case is expected.
func logSettleErr(operation string, err error) {
	switch {
	case err == nil:
	case errors.Is(err, amqp.ErrClosed):
		slog.Debug("Settling message on a closed channel", "operation", operation, "err", err)
	default:
		slog.Error("Settling message", "operation", operation, "err", err)
	}
}
