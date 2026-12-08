-- Ultraverse Retail Loyalty Retroactive Operation Demo Schema
-- Based on Appendix A & Section 3.4 of Ultraverse_retail_experiment_plan.docx

DROP TABLE IF EXISTS manufacturer_claim;
DROP TABLE IF EXISTS coupon_presented;
DROP TABLE IF EXISTS tier_coupon;
DROP TABLE IF EXISTS member_tier;
DROP TABLE IF EXISTS points_ledger;
DROP TABLE IF EXISTS basket_total;
DROP TABLE IF EXISTS basket_line;
DROP TABLE IF EXISTS basket_input;
DROP TABLE IF EXISTS coupons;
DROP TABLE IF EXISTS bg_price;
DROP TABLE IF EXISTS price;
DROP TABLE IF EXISTS products;

-- Static catalog (input)
CREATE TABLE products (
    product_id INT PRIMARY KEY,
    manufacturer_id INT NOT NULL,
    department VARCHAR(32) NOT NULL,
    product_category VARCHAR(64) NOT NULL,
    is_food TINYINT NOT NULL
) ENGINE=InnoDB;

-- Store-specific rice price schedule (input; mutated by load_price, target of S1/S1')
CREATE TABLE price (
    product_id INT NOT NULL,
    store_id INT NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL,
    unit_price INT NOT NULL,
    tax_rate DECIMAL(4,2) NOT NULL,
    PRIMARY KEY (product_id, store_id, valid_from),
    INDEX idx_price_lookup (store_id, product_id, valid_from, valid_to)
) ENGINE=InnoDB;

-- Store-common background prices for non-rice products (input, Section 4)
CREATE TABLE bg_price (
    product_id INT NOT NULL,
    ym CHAR(7) NOT NULL,
    unit_price INT NOT NULL,
    tax_rate DECIMAL(4,2) NOT NULL,
    PRIMARY KEY (product_id, ym)
) ENGINE=InnoDB;

-- Manufacturer coupons (input; target of S2)
CREATE TABLE coupons (
    coupon_upc BIGINT NOT NULL,
    product_id INT NOT NULL,
    campaign_id INT NOT NULL,
    manufacturer_id INT NOT NULL,
    disc_amount INT NOT NULL,
    PRIMARY KEY (coupon_upc, product_id),
    INDEX idx_coupons_upc (coupon_upc)
) ENGINE=InnoDB;

-- Basket decision input: non-rice lines (dunnhumby transactions; invariant on replay)
CREATE TABLE basket_input (
    basket_id BIGINT NOT NULL,
    line_no INT NOT NULL,
    household_id INT NOT NULL,
    store_id INT NOT NULL,
    sale_date DATE NOT NULL,
    ym CHAR(7) NOT NULL,
    product_id INT NOT NULL,
    quantity INT NOT NULL,
    PRIMARY KEY (basket_id, line_no),
    INDEX idx_bi_basket (basket_id)
) ENGINE=InnoDB;

-- Coupon presentation decisions (input; invariant on replay)
CREATE TABLE coupon_presented (
    basket_id BIGINT NOT NULL,
    coupon_upc BIGINT NOT NULL,
    household_id INT NOT NULL,
    is_tier TINYINT NOT NULL DEFAULT 0,
    PRIMARY KEY (basket_id, coupon_upc),
    INDEX idx_cp_hh (household_id),
    INDEX idx_cp_upc (coupon_upc)
) ENGINE=InnoDB;

-- Derived Table 1: basket lines (written by checkout, updated by redeem_coupon)
CREATE TABLE basket_line (
    basket_id BIGINT NOT NULL,
    line_no INT NOT NULL,
    household_id INT NOT NULL,
    store_id INT NOT NULL,
    ym CHAR(7) NOT NULL,
    product_id INT NOT NULL,
    department VARCHAR(32) NOT NULL,
    quantity INT NOT NULL,
    unit_price INT NOT NULL,
    line_amount INT NOT NULL,
    coupon_disc INT NOT NULL DEFAULT 0,
    claim_manufacturer_id INT NOT NULL DEFAULT 0,
    tax_rate DECIMAL(4,2) NOT NULL,
    PRIMARY KEY (basket_id, line_no),
    INDEX idx_bl_hh (household_id),
    INDEX idx_bl_store_prod (store_id, product_id),
    INDEX idx_bl_claim (claim_manufacturer_id, ym)
) ENGINE=InnoDB;

-- Derived Table 2: basket totals (written by checkout, updated by redeem_coupon)
CREATE TABLE basket_total (
    basket_id BIGINT PRIMARY KEY,
    household_id INT NOT NULL,
    store_id INT NOT NULL,
    sale_date DATE NOT NULL,
    ym CHAR(7) NOT NULL,
    subtotal INT NOT NULL,
    discount INT NOT NULL,
    tax INT NOT NULL,
    total INT NOT NULL,
    INDEX idx_bt_hh_ym (household_id, ym)
) ENGINE=InnoDB;

-- Derived Table 3: append-only points ledger (written by accrue_points)
CREATE TABLE points_ledger (
    basket_id BIGINT PRIMARY KEY,
    household_id INT NOT NULL,
    ym CHAR(7) NOT NULL,
    points INT NOT NULL,
    INDEX idx_pl_hh (household_id)
) ENGINE=InnoDB;

-- Derived Table 4: monthly household tier (written by evaluate_tier)
CREATE TABLE member_tier (
    household_id INT NOT NULL,
    ym CHAR(7) NOT NULL,
    tier VARCHAR(8) NOT NULL,
    qualifying_spend INT NOT NULL,
    PRIMARY KEY (household_id, ym),
    INDEX idx_mt_hh (household_id)
) ENGINE=InnoDB;

-- Derived Table 5: issued tier coupons (written by issue_tier_coupon)
CREATE TABLE tier_coupon (
    coupon_upc BIGINT PRIMARY KEY,
    household_id INT NOT NULL,
    ym CHAR(7) NOT NULL,
    scope_product_id INT NULL,
    scope_department VARCHAR(32) NULL,
    disc_amount INT NOT NULL,
    disc_rate DECIMAL(4,2) NOT NULL,
    valid_to DATE NOT NULL,
    INDEX idx_tc_hh (household_id)
) ENGINE=InnoDB;

-- Derived Table 6: append-only manufacturer claims (written by clear_claims, Appendix A)
CREATE TABLE manufacturer_claim (
    claim_id BIGINT PRIMARY KEY,
    manufacturer_id INT NOT NULL,
    ym CHAR(7) NOT NULL,
    basket_id BIGINT NOT NULL,
    coupon_upc BIGINT NOT NULL,
    amount INT NOT NULL,
    INDEX idx_mc_mfg_ym (manufacturer_id, ym),
    INDEX idx_mc_basket (basket_id)
) ENGINE=InnoDB;
