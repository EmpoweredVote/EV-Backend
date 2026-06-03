package treasury

import (
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// Municipality represents a city, county, or township with budget data
type Municipality struct {
	ID         uuid.UUID  `gorm:"type:uuid;primaryKey;default:uuid_generate_v4()" json:"id"`
	Name       string     `gorm:"not null" json:"name"`
	State      string     `gorm:"not null" json:"state"`
	EntityType string     `gorm:"not null;default:'city'" json:"entity_type"` // city, county, township
	Population   int      `json:"population"`
	CountyID   *uuid.UUID `gorm:"type:uuid" json:"county_id,omitempty"`
	HeroImageURL *string  `json:"hero_image_url,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`

	Budgets []Budget `gorm:"foreignKey:MunicipalityID" json:"budgets,omitempty"`
}

func (Municipality) TableName() string {
	return "treasury.municipalities"
}

// Budget represents a fiscal year budget for a municipality
type Budget struct {
	ID                  uuid.UUID      `gorm:"type:uuid;primaryKey;default:uuid_generate_v4()" json:"id"`
	MunicipalityID      uuid.UUID      `gorm:"type:uuid;not null;index:idx_budget_municipality_year_type,unique" json:"municipality_id"`
	FiscalYear          int            `gorm:"not null;index:idx_budget_municipality_year_type,unique" json:"fiscal_year"`
	DatasetType         string         `gorm:"not null;default:'operating';index:idx_budget_municipality_year_type,unique" json:"dataset_type"` // operating, revenue, salaries
	FiscalYearStartMonth int           `gorm:"not null;default:1" json:"fiscal_year_start_month"`                                               // 1=Jan (Indiana), 7=Jul (California)
	TotalBudget         float64        `gorm:"not null" json:"total_budget"`
	DataSource          string         `json:"data_source"`
	Hierarchy           pq.StringArray `gorm:"type:text[]" json:"hierarchy"`
	GeneratedAt         time.Time      `json:"generated_at"`
	CreatedAt           time.Time      `json:"created_at"`
	UpdatedAt           time.Time      `json:"updated_at"`

	Municipality Municipality     `gorm:"foreignKey:MunicipalityID" json:"municipality,omitempty"`
	Categories   []BudgetCategory `gorm:"foreignKey:BudgetID" json:"categories,omitempty"`
}

func (Budget) TableName() string {
	return "treasury.budgets"
}

// BudgetCategory represents a hierarchical category within a budget
type BudgetCategory struct {
	ID               uuid.UUID  `gorm:"type:uuid;primaryKey;default:uuid_generate_v4()" json:"id"`
	BudgetID         uuid.UUID  `gorm:"type:uuid;not null;index" json:"budget_id"`
	ParentID         *uuid.UUID `gorm:"type:uuid;index" json:"parent_id,omitempty"`
	Name             string     `gorm:"not null" json:"name"`
	Amount           float64    `gorm:"not null" json:"amount"`
	Percentage       float64    `json:"percentage"`
	Color            string     `json:"color"`
	Description      string     `json:"description,omitempty"`
	WhyMatters       string     `json:"whyMatters,omitempty"`
	HistoricalChange *float64   `json:"historicalChange,omitempty"`
	ItemCount        int        `gorm:"default:0" json:"items"`
	SortOrder        int        `gorm:"default:0" json:"sort_order"`
	Depth            int        `gorm:"default:0" json:"depth"` // 0=root, 1=child, etc.
	LinkKey          string     `json:"linkKey,omitempty"`      // For transaction linking

	Budget        Budget           `gorm:"foreignKey:BudgetID" json:"-"`
	Parent        *BudgetCategory  `gorm:"foreignKey:ParentID" json:"-"`
	Subcategories []BudgetCategory `gorm:"foreignKey:ParentID" json:"subcategories,omitempty"`
	LineItems     []BudgetLineItem `gorm:"foreignKey:CategoryID" json:"lineItems,omitempty"`
}

func (BudgetCategory) TableName() string {
	return "treasury.budget_categories"
}

// BudgetLineItem represents an individual line item within a category
type BudgetLineItem struct {
	ID             uuid.UUID `gorm:"type:uuid;primaryKey;default:uuid_generate_v4()" json:"id"`
	CategoryID     uuid.UUID `gorm:"type:uuid;not null;index" json:"categoryId"`
	Description    string    `gorm:"not null" json:"description"`
	ApprovedAmount float64   `json:"approvedAmount"`
	ActualAmount   float64   `json:"actualAmount"`

	// Salary-specific fields
	BasePay   *float64 `json:"basePay,omitempty"`
	Benefits  *float64 `json:"benefits,omitempty"`
	Overtime  *float64 `json:"overtime,omitempty"`
	Other     *float64 `json:"other,omitempty"`
	StartDate *string  `json:"startDate,omitempty"`

	// Transaction-specific fields
	Vendor          *string `json:"vendor,omitempty"`
	Date            *string `json:"date,omitempty"`
	PaymentMethod   *string `json:"paymentMethod,omitempty"`
	InvoiceNumber   *string `json:"invoiceNumber,omitempty"`
	Fund            *string `json:"fund,omitempty"`
	ExpenseCategory *string `json:"expenseCategory,omitempty"`

	Category BudgetCategory `gorm:"foreignKey:CategoryID" json:"-"`
}

func (BudgetLineItem) TableName() string {
	return "treasury.budget_line_items"
}
