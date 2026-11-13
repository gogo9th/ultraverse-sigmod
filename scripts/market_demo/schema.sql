CREATE TABLE market (
    segment_id INT PRIMARY KEY,
    step INT NOT NULL,
    market_id VARCHAR(8) NOT NULL,
    rice_type VARCHAR(16) NOT NULL,
    price DECIMAL(20,6) NOT NULL,
    volume DECIMAL(20,6) NOT NULL,
    volume_copy DECIMAL(20,6) DEFAULT NULL
) ENGINE=InnoDB;

CREATE TABLE producer_settlement (
    trade_id INT PRIMARY KEY,
    segment_id INT NOT NULL,
    agent_id VARCHAR(32) NOT NULL,
    quantity DECIMAL(20,6) NOT NULL,
    amount DECIMAL(26,6) DEFAULT NULL,
    FOREIGN KEY (segment_id) REFERENCES market(segment_id)
) ENGINE=InnoDB;

CREATE TABLE consumer_settlement (
    trade_id INT PRIMARY KEY,
    segment_id INT NOT NULL,
    agent_id VARCHAR(32) NOT NULL,
    quantity DECIMAL(20,6) NOT NULL,
    amount DECIMAL(26,6) DEFAULT NULL,
    FOREIGN KEY (segment_id) REFERENCES market(segment_id)
) ENGINE=InnoDB;

CREATE TABLE revenue (
    segment_id INT PRIMARY KEY,
    producer_amount DECIMAL(30,6) DEFAULT NULL,
    consumer_amount DECIMAL(30,6) DEFAULT NULL,
    FOREIGN KEY (segment_id) REFERENCES market(segment_id)
) ENGINE=InnoDB;

-- Independent observed quantity report. It intentionally has no cluster key/FK:
-- its exclusion must come from column analysis, not row partitioning.
CREATE TABLE volume_stats (
    segment_id INT PRIMARY KEY,
    observed_volume DECIMAL(20,6) NOT NULL,
    doubled_volume DECIMAL(20,6) DEFAULT NULL
) ENGINE=InnoDB;
