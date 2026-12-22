//holds the static inventory dataset

//catalog is what products exist, and inventory is basically what products are available rn :

package inventory

var stock = map[string]int{
	"P001": 24, // Mechanical Keyboard
	"P002": 51, // Wireless Mouse
	"P003": 18, // Gaming Headset
	"P004": 32, // USB-C Hub
	"P005": 12, // Laptop Stand
	"P006": 27, // Webcam
	"P007": 9,  // Monitor
	"P008": 45, // Desk Mat
	"P009": 16, // Bluetooth Speaker
	"P010": 6,  // Gaming Chair
}

//The map gives us constant-time lookups by product ID.
