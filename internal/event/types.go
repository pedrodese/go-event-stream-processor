package event

const (
	TypeUserCreated      = "user.created"
	TypeUserUpdated      = "user.updated"
	TypeUserDeleted      = "user.deleted"
	TypeOrderPlaced      = "order.placed"
	TypeOrderCancelled   = "order.cancelled"
	TypePaymentProcessed = "payment.processed"
)

type UserCreatedData struct {
	UserID   string `json:"user_id"`
	Email    string `json:"email"`
	Username string `json:"username"`
}

type OrderPlacedData struct {
	OrderID    string  `json:"order_id"`
	UserID     string  `json:"user_id"`
	TotalValue float64 `json:"total_value"`
	ItemCount  int     `json:"item_count"`
}

func NewUserCreated(source string, data UserCreatedData) (*Event, error) {
	return New(TypeUserCreated, source, map[string]interface{}{
		"user_id":  data.UserID,
		"email":    data.Email,
		"username": data.Username,
	})
}

func NewOrderPlaced(source string, data OrderPlacedData) (*Event, error) {
	return New(TypeOrderPlaced, source, map[string]interface{}{
		"order_id":    data.OrderID,
		"user_id":     data.UserID,
		"total_value": data.TotalValue,
		"item_count":  data.ItemCount,
	})
}
