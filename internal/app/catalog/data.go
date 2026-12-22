// sample product dataset
package catalog

import "github.com/dexisback/dappper/internal/app/model"

// very minimal catalog , intentionally:
var products = []model.Product{
	{
		ID:          "P001",
		Name:        "Mechanical Keyboard",
		Category:    "Electronics",
		Price:       3499,
		Description: "RGB mechanical keyboard with tactile switches",
	},
	{
		ID:          "P002",
		Name:        "Wireless Mouse",
		Category:    "Electronics",
		Price:       1299,
		Description: "Ergonomic wireless mouse with adjustable DPI",
	},
	{
		ID:          "P003",
		Name:        "Gaming Headset",
		Category:    "Electronics",
		Price:       2499,
		Description: "Over-ear gaming headset with surround sound",
	},
	{
		ID:          "P004",
		Name:        "USB-C Hub",
		Category:    "Accessories",
		Price:       1799,
		Description: "Multi-port USB-C hub with HDMI and USB ports",
	},
	{
		ID:          "P005",
		Name:        "Laptop Stand",
		Category:    "Accessories",
		Price:       999,
		Description: "Adjustable aluminum laptop stand",
	},
	{
		ID:          "P006",
		Name:        "Webcam",
		Category:    "Electronics",
		Price:       2199,
		Description: "1080p webcam with built-in microphone",
	},
	{
		ID:          "P007",
		Name:        "Monitor",
		Category:    "Electronics",
		Price:       12499,
		Description: "27-inch IPS monitor with 144Hz refresh rate",
	},
	{
		ID:          "P008",
		Name:        "Desk Mat",
		Category:    "Accessories",
		Price:       599,
		Description: "Large non-slip desk mat",
	},
	{
		ID:          "P009",
		Name:        "Bluetooth Speaker",
		Category:    "Electronics",
		Price:       1999,
		Description: "Portable Bluetooth speaker with deep bass",
	},
	{
		ID:          "P010",
		Name:        "Gaming Chair",
		Category:    "Furniture",
		Price:       8999,
		Description: "Ergonomic gaming chair with lumbar support",
	},
}
