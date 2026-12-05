USE fleet_dw;

CREATE TABLE IF NOT EXISTS dim_vehicle (
    vehicle_key BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    vehicle_id VARCHAR(20) NOT NULL,
    device_id VARCHAR(16) NOT NULL,
    tank_capacity_l DECIMAL(6, 2) NOT NULL,
    PRIMARY KEY (vehicle_key),
    UNIQUE KEY uk_dim_vehicle_vehicle_id (vehicle_id),
    UNIQUE KEY uk_dim_vehicle_device_id (device_id)
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dim_driver (
    driver_key BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    driver_id VARCHAR(16) NOT NULL,
    name VARCHAR(100) NOT NULL,
    PRIMARY KEY (driver_key),
    UNIQUE KEY uk_dim_driver_driver_id (driver_id)
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dim_time (
    time_key INT UNSIGNED NOT NULL,
    `date` DATE NOT NULL,
    hour TINYINT UNSIGNED NOT NULL,
    day_of_week TINYINT UNSIGNED NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    PRIMARY KEY (time_key),
    UNIQUE KEY uk_dim_time_date_hour (`date`, hour),
    KEY idx_dim_time_date (`date`),
    CONSTRAINT chk_dim_time_hour CHECK (hour BETWEEN 0 AND 23),
    CONSTRAINT chk_dim_time_day_of_week CHECK (day_of_week BETWEEN 1 AND 7)
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS dim_event_type (
    event_type_key SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT,
    event_type VARCHAR(32) NOT NULL,
    severity VARCHAR(16) NOT NULL,
    PRIMARY KEY (event_type_key),
    UNIQUE KEY uk_dim_event_type_event_type (event_type),
    CONSTRAINT chk_dim_event_type_severity
        CHECK (severity IN ('warning', 'critical'))
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci;

-- Granularitas: satu baris untuk satu trip yang selesai.
CREATE TABLE IF NOT EXISTS fact_trip (
    trip_id VARCHAR(64) NOT NULL,
    vehicle_key BIGINT UNSIGNED NOT NULL,
    driver_key BIGINT UNSIGNED NOT NULL,
    time_key INT UNSIGNED NOT NULL,
    start_time DATETIME NOT NULL,
    end_time DATETIME NOT NULL,
    distance_km DECIMAL(12, 3) NOT NULL,
    fuel_used_l DECIMAL(12, 3) NOT NULL,
    km_per_l DECIMAL(12, 3) NULL,
    avg_speed_kmh DECIMAL(8, 2) NOT NULL,
    max_speed_kmh DECIMAL(8, 2) NOT NULL,
    PRIMARY KEY (trip_id),
    KEY idx_fact_trip_vehicle (vehicle_key),
    KEY idx_fact_trip_driver (driver_key),
    KEY idx_fact_trip_time (time_key),
    KEY idx_fact_trip_start_time (start_time),
    CONSTRAINT fk_fact_trip_vehicle
        FOREIGN KEY (vehicle_key) REFERENCES dim_vehicle (vehicle_key),
    CONSTRAINT fk_fact_trip_driver
        FOREIGN KEY (driver_key) REFERENCES dim_driver (driver_key),
    CONSTRAINT fk_fact_trip_time
        FOREIGN KEY (time_key) REFERENCES dim_time (time_key)
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci
  COMMENT='Granularitas: satu baris per trip yang selesai.';

-- Granularitas: satu baris per pengemudi dan tanggal; kendaraan adalah assignment hari itu.
CREATE TABLE IF NOT EXISTS fact_driver_daily (
    `date` DATE NOT NULL,
    driver_key BIGINT UNSIGNED NOT NULL,
    vehicle_key BIGINT UNSIGNED NOT NULL,
    distance_km DECIMAL(12, 3) NOT NULL,
    harsh_braking_count INT UNSIGNED NOT NULL,
    harsh_accel_count INT UNSIGNED NOT NULL,
    overspeed_count INT UNSIGNED NOT NULL,
    driver_score DECIMAL(6, 2) NOT NULL,
    PRIMARY KEY (`date`, driver_key),
    KEY idx_fact_driver_daily_date (`date`),
    KEY idx_fact_driver_daily_vehicle (vehicle_key),
    KEY idx_fact_driver_daily_driver (driver_key),
    CONSTRAINT fk_fact_driver_daily_driver
        FOREIGN KEY (driver_key) REFERENCES dim_driver (driver_key),
    CONSTRAINT fk_fact_driver_daily_vehicle
        FOREIGN KEY (vehicle_key) REFERENCES dim_vehicle (vehicle_key)
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci
  COMMENT='Granularitas: satu baris per pengemudi dan tanggal.';

-- Granularitas: satu baris per event mengemudi yang terdeteksi.
CREATE TABLE IF NOT EXISTS fact_driving_event (
    event_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    vehicle_key BIGINT UNSIGNED NOT NULL,
    driver_key BIGINT UNSIGNED NOT NULL,
    time_key INT UNSIGNED NOT NULL,
    event_time DATETIME NOT NULL,
    event_type_key SMALLINT UNSIGNED NOT NULL,
    `value` DECIMAL(12, 4) NOT NULL,
    lat DECIMAL(9, 6) NULL,
    lon DECIMAL(9, 6) NULL,
    PRIMARY KEY (event_id),
    KEY idx_fact_driving_event_vehicle (vehicle_key),
    KEY idx_fact_driving_event_driver (driver_key),
    KEY idx_fact_driving_event_time (time_key),
    KEY idx_fact_driving_event_datetime (event_time),
    KEY idx_fact_driving_event_type (event_type_key),
    CONSTRAINT fk_fact_driving_event_vehicle
        FOREIGN KEY (vehicle_key) REFERENCES dim_vehicle (vehicle_key),
    CONSTRAINT fk_fact_driving_event_driver
        FOREIGN KEY (driver_key) REFERENCES dim_driver (driver_key),
    CONSTRAINT fk_fact_driving_event_time
        FOREIGN KEY (time_key) REFERENCES dim_time (time_key),
    CONSTRAINT fk_fact_driving_event_type
        FOREIGN KEY (event_type_key) REFERENCES dim_event_type (event_type_key)
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci
  COMMENT='Granularitas: satu baris per event mengemudi yang terdeteksi.';

-- Granularitas: satu baris per alert yang terdeteksi.
CREATE TABLE IF NOT EXISTS fact_alert (
    alert_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    vehicle_key BIGINT UNSIGNED NOT NULL,
    driver_key BIGINT UNSIGNED NOT NULL,
    time_key INT UNSIGNED NOT NULL,
    alert_time DATETIME NOT NULL,
    event_type_key SMALLINT UNSIGNED NOT NULL,
    severity VARCHAR(16) NOT NULL,
    fuel_drop_l DECIMAL(10, 3) NULL,
    fuel_drop_pct DECIMAL(7, 3) NULL,
    PRIMARY KEY (alert_id),
    KEY idx_fact_alert_vehicle (vehicle_key),
    KEY idx_fact_alert_driver (driver_key),
    KEY idx_fact_alert_time (time_key),
    KEY idx_fact_alert_datetime (alert_time),
    KEY idx_fact_alert_type (event_type_key),
    CONSTRAINT fk_fact_alert_vehicle
        FOREIGN KEY (vehicle_key) REFERENCES dim_vehicle (vehicle_key),
    CONSTRAINT fk_fact_alert_driver
        FOREIGN KEY (driver_key) REFERENCES dim_driver (driver_key),
    CONSTRAINT fk_fact_alert_time
        FOREIGN KEY (time_key) REFERENCES dim_time (time_key),
    CONSTRAINT fk_fact_alert_type
        FOREIGN KEY (event_type_key) REFERENCES dim_event_type (event_type_key),
    CONSTRAINT chk_fact_alert_severity CHECK (severity IN ('warning', 'critical'))
) ENGINE=InnoDB
  DEFAULT CHARACTER SET=utf8mb4
  COLLATE=utf8mb4_unicode_ci
  COMMENT='Granularitas: satu baris per alert yang terdeteksi.';
