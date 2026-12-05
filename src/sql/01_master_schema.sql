USE fleet_master;

CREATE TABLE IF NOT EXISTS vehicles (
    vehicle_id VARCHAR(20) NOT NULL,
    device_id VARCHAR(16) NOT NULL,
    tank_capacity_l DECIMAL(6, 2) NOT NULL,
    PRIMARY KEY (vehicle_id),
    UNIQUE KEY uk_vehicles_device_id (device_id),
    CONSTRAINT chk_vehicles_tank_capacity
        CHECK (tank_capacity_l BETWEEN 200 AND 400)
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS drivers (
    driver_id VARCHAR(16) NOT NULL,
    name VARCHAR(100) NOT NULL,
    PRIMARY KEY (driver_id)
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS assignments (
    assignment_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    vehicle_id VARCHAR(20) NOT NULL,
    driver_id VARCHAR(16) NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL,
    PRIMARY KEY (assignment_id),
    UNIQUE KEY uk_assignments_vehicle_valid_from (vehicle_id, valid_from),
    KEY idx_assignments_driver_dates (driver_id, valid_from, valid_to),
    CONSTRAINT fk_assignments_vehicle
        FOREIGN KEY (vehicle_id) REFERENCES vehicles (vehicle_id),
    CONSTRAINT fk_assignments_driver
        FOREIGN KEY (driver_id) REFERENCES drivers (driver_id),
    CONSTRAINT chk_assignments_valid_dates
        CHECK (valid_to >= valid_from)
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS thresholds (
    name VARCHAR(64) NOT NULL,
    value DECIMAL(10, 3) NOT NULL,
    unit VARCHAR(32) NOT NULL,
    PRIMARY KEY (name)
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;
