package middleware

func CreateQueueMiddleware(queueName string, connectionSettings ConnSettings) (Middleware, error) {
	return NewQueueMiddleware(queueName, connectionSettings)
}

// CreateExchangeMiddleware consumes keys through queueName, or through an anonymous queue if it is empty. A producer
// passes no keys and gets no queue.
func CreateExchangeMiddleware(exchange string, queueName string, keys []string, connectionSettings ConnSettings) (Router, error) {
	return NewExchangeMiddleware(exchange, queueName, keys, connectionSettings)
}

// DeclareQueue creates the named queue bound to keys if it doesn't exist yet, so that a producer that starts before
// its consumer doesn't publish to a key without a queue, where rabbit drops the message.
func DeclareQueue(exchange string, queueName string, keys []string, connectionSettings ConnSettings) error {
	declared, err := NewExchangeMiddleware(exchange, queueName, keys, connectionSettings)
	if err != nil {
		return err
	}
	return declared.Close()
}
