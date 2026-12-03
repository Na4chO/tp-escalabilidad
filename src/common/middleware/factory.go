package middleware

func CreateQueueMiddleware(queueName string, connectionSettings ConnSettings) (Middleware, error) {
	return NewQueueMiddleware(queueName, connectionSettings)
}

func CreateExchangeMiddleware(exchange string, keys []string, connectionSettings ConnSettings, queueName string) (Router, error) {
	return NewExchangeMiddleware(exchange, keys, connectionSettings, queueName)
}

func CreateExclusiveExchangeMiddleware(exchange string, keys []string, connectionSettings ConnSettings, queueName string) (Router, error) {
	return NewExclusiveExchangeMiddleware(exchange, keys, connectionSettings, queueName)
}
