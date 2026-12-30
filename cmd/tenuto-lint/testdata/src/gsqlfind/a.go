package gsqlfind

import "github.com/donutnomad/gsql"

type row struct{}

type store struct{}

func (store) Find() {}

func list(db any) {
	gsql.Query[row]{}.Find(db) // want `infradb.Find`
	gsql.Query[row]{}.Count(db)
	store{}.Find()
	//lint:allow gsqlfind 错误在外层检查
	gsql.Query[row]{}.Find(db)
	//lint:allow gsqlfind
	gsql.Query[row]{}.Find(db) // want `infradb.Find`
}
