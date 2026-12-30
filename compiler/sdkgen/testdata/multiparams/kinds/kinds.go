// Package kinds 是多参数 Activity 的参数类型所在的第三个包。
package kinds

type ID string

type Tags []string

type Item struct {
	Name string `json:"name"`
}

type AliasItem = Item

type NamedItem Item

type Map = map[string]any

type NamedMap map[string]any

type Chained = NamedItem
