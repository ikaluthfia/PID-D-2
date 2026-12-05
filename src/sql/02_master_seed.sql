USE fleet_master;

INSERT INTO vehicles (vehicle_id, device_id, tank_capacity_l) VALUES
    ('B 9001 KX', 'TRK-001', 228),
    ('B 9002 KX', 'TRK-002', 235),
    ('B 9003 KX', 'TRK-003', 222),
    ('B 9004 KX', 'TRK-004', 255),
    ('B 9005 KX', 'TRK-005', 250),
    ('B 9006 KX', 'TRK-006', 256),
    ('B 9007 KX', 'TRK-007', 394),
    ('B 9008 KX', 'TRK-008', 271),
    ('B 9009 KX', 'TRK-009', 226),
    ('B 9010 KX', 'TRK-010', 354),
    ('B 9011 KX', 'TRK-011', 337),
    ('B 9012 KX', 'TRK-012', 341),
    ('B 9013 KX', 'TRK-013', 347),
    ('B 9014 KX', 'TRK-014', 258),
    ('B 9015 KX', 'TRK-015', 225),
    ('B 9016 KX', 'TRK-016', 241),
    ('B 9017 KX', 'TRK-017', 379),
    ('B 9018 KX', 'TRK-018', 362),
    ('B 9019 KX', 'TRK-019', 318),
    ('B 9020 KX', 'TRK-020', 376)
ON DUPLICATE KEY UPDATE
    device_id = VALUES(device_id),
    tank_capacity_l = VALUES(tank_capacity_l);

INSERT INTO drivers (driver_id, name) VALUES
    ('DRV-001', 'Ari Wibowo'),
    ('DRV-002', 'Bima Saputra'),
    ('DRV-003', 'Citra Nugraha'),
    ('DRV-004', 'Dedi Firmansyah'),
    ('DRV-005', 'Eka Prasetyo'),
    ('DRV-006', 'Farah Lestari'),
    ('DRV-007', 'Gilang Ramadhan'),
    ('DRV-008', 'Hana Permata'),
    ('DRV-009', 'Indra Kurniawan'),
    ('DRV-010', 'Joko Santoso'),
    ('DRV-011', 'Karin Puspita'),
    ('DRV-012', 'Lukman Hakim'),
    ('DRV-013', 'Maya Anggraini'),
    ('DRV-014', 'Nanda Wijaya'),
    ('DRV-015', 'Oki Setiawan'),
    ('DRV-016', 'Putri Handayani'),
    ('DRV-017', 'Rafi Hidayat'),
    ('DRV-018', 'Sari Maharani'),
    ('DRV-019', 'Teguh Prabowo'),
    ('DRV-020', 'Vina Oktaviani')
ON DUPLICATE KEY UPDATE
    name = VALUES(name);

INSERT INTO assignments (vehicle_id, driver_id, valid_from, valid_to) VALUES
    ('B 9001 KX', 'DRV-001', '2026-11-20', '2026-12-10'),
    ('B 9002 KX', 'DRV-002', '2026-11-20', '2026-12-10'),
    ('B 9003 KX', 'DRV-003', '2026-11-20', '2026-11-30'),
    ('B 9003 KX', 'DRV-011', '2026-12-01', '2026-12-03'),
    ('B 9003 KX', 'DRV-003', '2026-12-04', '2026-12-10'),
    ('B 9004 KX', 'DRV-004', '2026-11-20', '2026-12-10'),
    ('B 9005 KX', 'DRV-005', '2026-11-20', '2026-11-30'),
    ('B 9005 KX', 'DRV-018', '2026-12-01', '2026-12-03'),
    ('B 9005 KX', 'DRV-005', '2026-12-04', '2026-12-10'),
    ('B 9006 KX', 'DRV-006', '2026-11-20', '2026-12-10'),
    ('B 9007 KX', 'DRV-007', '2026-11-20', '2026-11-30'),
    ('B 9007 KX', 'DRV-014', '2026-12-01', '2026-12-03'),
    ('B 9007 KX', 'DRV-007', '2026-12-04', '2026-12-10'),
    ('B 9008 KX', 'DRV-008', '2026-11-20', '2026-12-10'),
    ('B 9009 KX', 'DRV-009', '2026-11-20', '2026-12-10'),
    ('B 9010 KX', 'DRV-010', '2026-11-20', '2026-12-10'),
    ('B 9011 KX', 'DRV-011', '2026-11-20', '2026-11-30'),
    ('B 9011 KX', 'DRV-003', '2026-12-01', '2026-12-03'),
    ('B 9011 KX', 'DRV-011', '2026-12-04', '2026-12-10'),
    ('B 9012 KX', 'DRV-012', '2026-11-20', '2026-11-30'),
    ('B 9012 KX', 'DRV-019', '2026-12-01', '2026-12-03'),
    ('B 9012 KX', 'DRV-012', '2026-12-04', '2026-12-10'),
    ('B 9013 KX', 'DRV-013', '2026-11-20', '2026-12-10'),
    ('B 9014 KX', 'DRV-014', '2026-11-20', '2026-11-30'),
    ('B 9014 KX', 'DRV-007', '2026-12-01', '2026-12-03'),
    ('B 9014 KX', 'DRV-014', '2026-12-04', '2026-12-10'),
    ('B 9015 KX', 'DRV-015', '2026-11-20', '2026-12-10'),
    ('B 9016 KX', 'DRV-016', '2026-11-20', '2026-12-10'),
    ('B 9017 KX', 'DRV-017', '2026-11-20', '2026-12-10'),
    ('B 9018 KX', 'DRV-018', '2026-11-20', '2026-11-30'),
    ('B 9018 KX', 'DRV-005', '2026-12-01', '2026-12-03'),
    ('B 9018 KX', 'DRV-018', '2026-12-04', '2026-12-10'),
    ('B 9019 KX', 'DRV-019', '2026-11-20', '2026-11-30'),
    ('B 9019 KX', 'DRV-012', '2026-12-01', '2026-12-03'),
    ('B 9019 KX', 'DRV-019', '2026-12-04', '2026-12-10'),
    ('B 9020 KX', 'DRV-020', '2026-11-20', '2026-12-10')
ON DUPLICATE KEY UPDATE
    driver_id = VALUES(driver_id),
    valid_to = VALUES(valid_to);

INSERT INTO thresholds (name, value, unit) VALUES
    ('harsh_braking_ms2', -3.5, 'm/s²'),
    ('harsh_accel_ms2', 3.0, 'm/s²'),
    ('overspeed_kmh', 90, 'km/jam'),
    ('fuel_drop_pct', 10, '%'),
    ('fuel_window_min', 5, 'menit'),
    ('stopped_speed_kmh', 2, 'km/jam'),
    ('gps_jump_max_kmh', 200, 'km/jam'),
    ('late_watermark_min', 2, 'menit'),
    ('penalty_harsh_braking', 5, 'poin per event'),
    ('penalty_harsh_accel', 3, 'poin per event'),
    ('penalty_overspeed', 2, 'poin per event')
ON DUPLICATE KEY UPDATE
    value = VALUES(value),
    unit = VALUES(unit);
