package storage

import (
	"fmt"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type JobRecord struct {
	ID        uint      `gorm:"primaryKey"`
	Spec      string    `gorm:"type:text"`
	Status    string    `gorm:"size:64;index"`
	CreatedAt time.Time `gorm:"index"`
	UpdatedAt time.Time
}

func (JobRecord) TableName() string {
	return "energy_jobs"
}

type PostgresClient struct {
	db *gorm.DB
}

func NewPostgresClient(dsn string) (*PostgresClient, error) {
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		return nil, fmt.Errorf("storage: failed to connect postgres: %w", err)
	}
	if err := db.AutoMigrate(&JobRecord{}); err != nil {
		return nil, fmt.Errorf("storage: failed to auto-migrate: %w", err)
	}
	return &PostgresClient{db: db}, nil
}

func (c *PostgresClient) SaveJob(spec, status string) error {
	record := JobRecord{
		Spec:   spec,
		Status: status,
	}
	return c.db.Create(&record).Error
}

func (c *PostgresClient) QueryJobHistory() ([]JobRecord, error) {
	var records []JobRecord
	err := c.db.Order("created_at DESC").Limit(100).Find(&records).Error
	return records, err
}

func (c *PostgresClient) Close() error {
	sqlDB, err := c.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}
