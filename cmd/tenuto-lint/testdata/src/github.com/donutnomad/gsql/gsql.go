package gsql

type Query[T any] struct{}

func (Query[T]) Find(db any) ([]*T, error)   { return nil, nil }
func (Query[T]) Count(db any) (int64, error) { return 0, nil }
