package txreplay

type tx struct{}

func (tx) load() (int, error) { return 0, nil }

type store struct{ last int }

func (store) RunInTx(fn func(tx) error) error { return fn(tx{}) }
func (store) Other(fn func(tx) error) error   { return fn(tx{}) }

type result struct{ ID, Count int }

func bad(s *store, cond bool) (int, []int, result) {
	var id, count int
	var ids []int
	var out result
	s.RunInTx(func(t tx) error {
		if cond {
			id = 1 // want `id 在外层声明`
		}
		ids = append(ids, 1) // want `ids 在外层声明`
		count++              // want `count 在外层声明`
		out.ID = 2           // want `out 在外层声明`
		return nil
	})
	return id + count, ids, out
}

func early(s *store, cond bool) (id int) {
	s.RunInTx(func(t tx) error {
		if cond {
			return nil
		}
		id = 1 // want `id 在外层声明`
		return nil
	})
	return id
}

func good(s *store, cond bool) (int, []int, result) {
	var id, loaded int
	var ids []int
	var out result
	var err error
	s.RunInTx(func(t tx) error {
		id, ids, out = 0, nil, result{}
		local := 0
		if loaded, err = t.load(); err != nil {
			return err
		}
		if cond {
			id = 1
			return nil
		}
		ids = append(ids, 1)
		out.ID = 2
		local++
		s.last = local
		return nil
	})
	s.Other(func(t tx) error {
		loaded++
		return nil
	})
	return id + loaded, ids, out
}
