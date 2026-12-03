package middleware

type QueueMiddleware struct {
	*connection
}

func NewQueueMiddleware(queueName string, connectionSettings ConnSettings) (Middleware, error) {
	c, err := dial(connectionSettings)
	if err != nil {
		return nil, err
	}
	if err := c.declareQueue(queueName, false); err != nil {
		_ = c.Close()
		return nil, err
	}
	c.queue = queueName
	return &QueueMiddleware{connection: c}, nil
}

func (qm *QueueMiddleware) Send(msg Message) error {
	return qm.publish("", qm.queue, msg)
}
