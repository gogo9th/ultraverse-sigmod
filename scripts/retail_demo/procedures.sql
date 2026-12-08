-- Ultraverse Retail Loyalty Stored Procedures (7 procedures, Section 3.5 & Appendix B)
-- Parser constraints respected:
--   - No INSERT ... SELECT, no CASE, no cursors
--   - SELECT ... INTO + INSERT/UPDATE, IF/ELSE, WHILE
--   - Single-assignment style where practical for ProcMatcher symbol tracing
--   - Integer yen math with FLOOR(...) for bit-exact parity with Python oracle

DELIMITER $$

-- 1. Monthly / correction price registration for store x rice product
DROP PROCEDURE IF EXISTS load_price$$
CREATE PROCEDURE load_price(
    IN p_store INT,
    IN p_product INT,
    IN p_valid_from DATE,
    IN p_valid_to DATE,
    IN p_unit_price INT,
    IN p_tax_rate DECIMAL(4,2)
)
BEGIN
    DELETE FROM price
    WHERE product_id = p_product
      AND store_id = p_store
      AND valid_from = p_valid_from;

    INSERT INTO price (product_id, store_id, valid_from, valid_to, unit_price, tax_rate)
    VALUES (p_product, p_store, p_valid_from, p_valid_to, p_unit_price, p_tax_rate);
END$$

-- 2. Basket checkout: materializes basket_line and basket_total
--    p_rice_prod = 0 when basket has no rice; otherwise 9001001 or 9001002.
DROP PROCEDURE IF EXISTS checkout$$
CREATE PROCEDURE checkout(
    IN p_basket BIGINT,
    IN p_hh INT,
    IN p_store INT,
    IN p_sale_date DATE,
    IN p_ym CHAR(7),
    IN p_rice_prod INT,
    IN p_rice_qty INT
)
BEGIN
    DECLARE v_n INT DEFAULT 0;
    DECLARE v_i INT DEFAULT 1;
    DECLARE v_prod INT DEFAULT 0;
    DECLARE v_qty INT DEFAULT 0;
    DECLARE v_price INT DEFAULT 0;
    DECLARE v_tax_rate DECIMAL(4,2) DEFAULT 0.08;
    DECLARE v_dept VARCHAR(32) DEFAULT 'GROCERY';
    DECLARE v_rice_price INT DEFAULT 0;
    DECLARE v_rice_tax DECIMAL(4,2) DEFAULT 0.08;
    DECLARE v_rice_line_no INT DEFAULT 0;
    DECLARE v_sub8 INT DEFAULT 0;
    DECLARE v_sub10 INT DEFAULT 0;
    DECLARE v_subtotal INT DEFAULT 0;
    DECLARE v_tax INT DEFAULT 0;
    DECLARE v_total INT DEFAULT 0;

    SELECT COUNT(*) INTO v_n
    FROM basket_input
    WHERE basket_id = p_basket;

    SET v_i = 1;
    WHILE v_i <= v_n DO
        SELECT product_id, quantity
        INTO v_prod, v_qty
        FROM basket_input
        WHERE basket_id = p_basket AND line_no = v_i;

        SELECT unit_price, tax_rate
        INTO v_price, v_tax_rate
        FROM bg_price
        WHERE product_id = v_prod AND ym = p_ym;

        SELECT department
        INTO v_dept
        FROM products
        WHERE product_id = v_prod;

        INSERT INTO basket_line (
            basket_id, line_no, household_id, store_id, ym,
            product_id, department, quantity, unit_price, line_amount,
            coupon_disc, claim_manufacturer_id, tax_rate
        )
        VALUES (
            p_basket, v_i, p_hh, p_store, p_ym,
            v_prod, v_dept, v_qty, v_price, v_qty * v_price,
            0, 0, v_tax_rate
        );

        SET v_i = v_i + 1;
    END WHILE;

    IF p_rice_prod > 0 THEN
        SET v_rice_line_no = v_n + 1;
        SELECT unit_price, tax_rate
        INTO v_rice_price, v_rice_tax
        FROM price
        WHERE product_id = p_rice_prod
          AND store_id = p_store
          AND valid_from <= p_sale_date
          AND valid_to >= p_sale_date
        ORDER BY valid_from DESC
        LIMIT 1;

        INSERT INTO basket_line (
            basket_id, line_no, household_id, store_id, ym,
            product_id, department, quantity, unit_price, line_amount,
            coupon_disc, claim_manufacturer_id, tax_rate
        )
        VALUES (
            p_basket, v_rice_line_no, p_hh, p_store, p_ym,
            p_rice_prod, 'RICE', p_rice_qty, v_rice_price, p_rice_qty * v_rice_price,
            0, 0, v_rice_tax
        );
    END IF;

    SELECT COALESCE(SUM(line_amount), 0) INTO v_sub8
    FROM basket_line
    WHERE basket_id = p_basket AND tax_rate = 0.08;

    SELECT COALESCE(SUM(line_amount), 0) INTO v_sub10
    FROM basket_line
    WHERE basket_id = p_basket AND tax_rate = 0.10;

    SET v_subtotal = v_sub8 + v_sub10;
    SET v_tax = FLOOR((v_sub8 * 8) / 100) + FLOOR((v_sub10 * 10) / 100);
    SET v_total = v_subtotal + v_tax;

    INSERT INTO basket_total (
        basket_id, household_id, store_id, sale_date, ym,
        subtotal, discount, tax, total
    )
    VALUES (
        p_basket, p_hh, p_store, p_sale_date, p_ym,
        v_subtotal, 0, v_tax, v_total
    );
END$$

-- 3. Coupon redemption: applies either a tier coupon (p_is_tier=1) or a manufacturer coupon (p_is_tier=0)
DROP PROCEDURE IF EXISTS redeem_coupon$$
CREATE PROCEDURE redeem_coupon(
    IN p_basket BIGINT,
    IN p_hh INT,
    IN p_coupon_upc BIGINT,
    IN p_is_tier INT
)
BEGIN
    DECLARE v_presented INT DEFAULT 0;
    DECLARE v_found INT DEFAULT 0;
    DECLARE v_target_line INT DEFAULT 0;
    DECLARE v_line_amount INT DEFAULT 0;
    DECLARE v_cur_disc INT DEFAULT 0;
    DECLARE v_avail INT DEFAULT 0;
    DECLARE v_disc_amount INT DEFAULT 0;
    DECLARE v_disc_rate DECIMAL(4,2) DEFAULT 0.00;
    DECLARE v_scope_dept VARCHAR(32) DEFAULT '';
    DECLARE v_mfg_id INT DEFAULT 0;
    DECLARE v_apply_disc INT DEFAULT 0;
    DECLARE v_net8 INT DEFAULT 0;
    DECLARE v_net10 INT DEFAULT 0;
    DECLARE v_subtotal INT DEFAULT 0;
    DECLARE v_total_disc INT DEFAULT 0;
    DECLARE v_tax INT DEFAULT 0;
    DECLARE v_total INT DEFAULT 0;

    SELECT COUNT(*) INTO v_presented
    FROM coupon_presented
    WHERE basket_id = p_basket
      AND coupon_upc = p_coupon_upc
      AND household_id = p_hh;

    IF v_presented > 0 THEN
        IF p_is_tier = 1 THEN
            SELECT COUNT(*) INTO v_found
            FROM tier_coupon
            WHERE coupon_upc = p_coupon_upc AND household_id = p_hh;

            IF v_found > 0 THEN
                SELECT scope_department, disc_amount, disc_rate
                INTO v_scope_dept, v_disc_amount, v_disc_rate
                FROM tier_coupon
                WHERE coupon_upc = p_coupon_upc AND household_id = p_hh;

                SELECT COALESCE(MIN(line_no), 0) INTO v_target_line
                FROM basket_line
                WHERE basket_id = p_basket AND department = v_scope_dept;

                IF v_target_line > 0 THEN
                    SELECT line_amount, coupon_disc
                    INTO v_line_amount, v_cur_disc
                    FROM basket_line
                    WHERE basket_id = p_basket AND line_no = v_target_line;

                    SET v_avail = v_line_amount - v_cur_disc;
                    IF v_disc_amount > 0 THEN
                        SET v_apply_disc = v_disc_amount;
                    ELSE
                        SET v_apply_disc = FLOOR((v_line_amount * CAST(ROUND(v_disc_rate * 100) AS SIGNED)) / 100);
                    END IF;
                    IF v_apply_disc > v_avail THEN
                        SET v_apply_disc = v_avail;
                    END IF;

                    IF v_apply_disc > 0 THEN
                        UPDATE basket_line
                        SET coupon_disc = coupon_disc + v_apply_disc
                        WHERE basket_id = p_basket AND line_no = v_target_line;
                    END IF;
                END IF;
            END IF;
        ELSE
            SELECT COUNT(*) INTO v_found
            FROM coupons
            WHERE coupon_upc = p_coupon_upc;

            IF v_found > 0 THEN
                SELECT COALESCE(MIN(basket_line.line_no), 0) INTO v_target_line
                FROM basket_line
                INNER JOIN coupons ON coupons.product_id = basket_line.product_id
                WHERE basket_line.basket_id = p_basket AND coupons.coupon_upc = p_coupon_upc;

                IF v_target_line > 0 THEN
                    SELECT basket_line.line_amount, basket_line.coupon_disc, coupons.disc_amount, coupons.manufacturer_id
                    INTO v_line_amount, v_cur_disc, v_disc_amount, v_mfg_id
                    FROM basket_line
                    INNER JOIN coupons ON coupons.product_id = basket_line.product_id
                    WHERE basket_line.basket_id = p_basket
                      AND basket_line.line_no = v_target_line
                      AND coupons.coupon_upc = p_coupon_upc
                    LIMIT 1;

                    SET v_avail = v_line_amount - v_cur_disc;
                    SET v_apply_disc = v_disc_amount;
                    IF v_apply_disc > v_avail THEN
                        SET v_apply_disc = v_avail;
                    END IF;

                    IF v_apply_disc > 0 THEN
                        UPDATE basket_line
                        SET coupon_disc = coupon_disc + v_apply_disc,
                            claim_manufacturer_id = v_mfg_id
                        WHERE basket_id = p_basket AND line_no = v_target_line;
                    END IF;
                END IF;
            END IF;
        END IF;

        IF v_apply_disc > 0 THEN
            SELECT COALESCE(SUM(line_amount), 0), COALESCE(SUM(coupon_disc), 0)
            INTO v_subtotal, v_total_disc
            FROM basket_line
            WHERE basket_id = p_basket;

            SELECT COALESCE(SUM(line_amount - coupon_disc), 0) INTO v_net8
            FROM basket_line
            WHERE basket_id = p_basket AND tax_rate = 0.08;

            SELECT COALESCE(SUM(line_amount - coupon_disc), 0) INTO v_net10
            FROM basket_line
            WHERE basket_id = p_basket AND tax_rate = 0.10;

            SET v_tax = FLOOR((v_net8 * 8) / 100) + FLOOR((v_net10 * 10) / 100);
            SET v_total = v_subtotal - v_total_disc + v_tax;

            UPDATE basket_total
            SET discount = v_total_disc,
                tax = v_tax,
                total = v_total
            WHERE basket_id = p_basket AND household_id = p_hh;
        END IF;
    END IF;
END$$

-- 4. Points accrual: 0.5% base, 1.0% if previous month tier was Gold
DROP PROCEDURE IF EXISTS accrue_points$$
CREATE PROCEDURE accrue_points(
    IN p_basket BIGINT,
    IN p_hh INT,
    IN p_prev_ym CHAR(7),
    IN p_cur_ym CHAR(7)
)
BEGIN
    DECLARE v_total INT DEFAULT 0;
    DECLARE v_tier_cnt INT DEFAULT 0;
    DECLARE v_tier VARCHAR(8) DEFAULT 'Bronze';
    DECLARE v_rate_milli INT DEFAULT 5;
    DECLARE v_points INT DEFAULT 0;

    SELECT total INTO v_total
    FROM basket_total
    WHERE basket_id = p_basket AND household_id = p_hh;

    SELECT COUNT(*) INTO v_tier_cnt
    FROM member_tier
    WHERE household_id = p_hh AND ym = p_prev_ym;

    IF v_tier_cnt > 0 THEN
        SELECT tier INTO v_tier
        FROM member_tier
        WHERE household_id = p_hh AND ym = p_prev_ym;
    END IF;

    IF v_tier = 'Gold' THEN
        SET v_rate_milli = 10;
    END IF;

    SET v_points = FLOOR((v_total * v_rate_milli) / 1000);

    INSERT INTO points_ledger (basket_id, household_id, ym, points)
    VALUES (p_basket, p_hh, p_cur_ym, v_points);
END$$

-- 5. Monthly tier evaluation: absolute thresholds (Gold >= 50,000; Silver >= 20,000; else Bronze)
DROP PROCEDURE IF EXISTS evaluate_tier$$
CREATE PROCEDURE evaluate_tier(
    IN p_hh INT,
    IN p_ym CHAR(7)
)
BEGIN
    DECLARE v_spend INT DEFAULT 0;
    DECLARE v_tier VARCHAR(8) DEFAULT 'Bronze';

    SELECT COALESCE(SUM(total), 0) INTO v_spend
    FROM basket_total
    WHERE household_id = p_hh AND ym = p_ym;

    IF v_spend >= 50000 THEN
        SET v_tier = 'Gold';
    ELSEIF v_spend >= 20000 THEN
        SET v_tier = 'Silver';
    END IF;

    INSERT INTO member_tier (household_id, ym, tier, qualifying_spend)
    VALUES (p_hh, p_ym, v_tier, v_spend);
END$$

-- 6. Monthly tier coupon issuance
--    Gold: rice 5kg 300 yen coupon + grocery 5% coupon
--    Silver: rice 5kg 150 yen coupon
DROP PROCEDURE IF EXISTS issue_tier_coupon$$
CREATE PROCEDURE issue_tier_coupon(
    IN p_hh INT,
    IN p_ym CHAR(7),
    IN p_valid_to DATE,
    IN p_rice_coupon_upc BIGINT,
    IN p_food_coupon_upc BIGINT
)
BEGIN
    DECLARE v_tier VARCHAR(8) DEFAULT 'Bronze';

    SELECT tier INTO v_tier
    FROM member_tier
    WHERE household_id = p_hh AND ym = p_ym;

    IF v_tier = 'Gold' THEN
        INSERT INTO tier_coupon (
            coupon_upc, household_id, ym, scope_product_id, scope_department,
            disc_amount, disc_rate, valid_to
        )
        VALUES (
            p_rice_coupon_upc, p_hh, p_ym, NULL, 'RICE',
            300, 0.00, p_valid_to
        );

        INSERT INTO tier_coupon (
            coupon_upc, household_id, ym, scope_product_id, scope_department,
            disc_amount, disc_rate, valid_to
        )
        VALUES (
            p_food_coupon_upc, p_hh, p_ym, NULL, 'GROCERY',
            0, 0.05, p_valid_to
        );
    ELSEIF v_tier = 'Silver' THEN
        INSERT INTO tier_coupon (
            coupon_upc, household_id, ym, scope_product_id, scope_department,
            disc_amount, disc_rate, valid_to
        )
        VALUES (
            p_rice_coupon_upc, p_hh, p_ym, NULL, 'RICE',
            150, 0.00, p_valid_to
        );
    END IF;
END$$

-- 7. Monthly manufacturer claim clearing (append-only, per basket & coupon per Appendix A)
DROP PROCEDURE IF EXISTS clear_claims$$
CREATE PROCEDURE clear_claims(
    IN p_claim_id BIGINT,
    IN p_manufacturer_id INT,
    IN p_ym CHAR(7),
    IN p_basket_id BIGINT,
    IN p_coupon_upc BIGINT
)
BEGIN
    DECLARE v_amount INT DEFAULT 0;

    SELECT COALESCE(SUM(coupon_disc), 0) INTO v_amount
    FROM basket_line
    WHERE basket_id = p_basket_id
      AND claim_manufacturer_id = p_manufacturer_id
      AND ym = p_ym;

    IF v_amount > 0 THEN
        INSERT INTO manufacturer_claim (claim_id, manufacturer_id, ym, basket_id, coupon_upc, amount)
        VALUES (p_claim_id, p_manufacturer_id, p_ym, p_basket_id, p_coupon_upc, v_amount);
    END IF;
END$$

DELIMITER ;
