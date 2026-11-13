DELIMITER $$
CREATE PROCEDURE SetMarketPrice(IN p_segment INT, IN p_price DECIMAL(20,6))
BEGIN
    UPDATE market SET price = p_price WHERE segment_id = p_segment;
END$$

CREATE PROCEDURE SettleProducer(IN p_trade INT, IN p_segment INT)
BEGIN
    DECLARE v_price DECIMAL(20,6);
    SELECT price INTO v_price FROM market WHERE segment_id = p_segment;
    UPDATE producer_settlement SET amount = ROUND(quantity * v_price, 6)
    WHERE trade_id = p_trade AND segment_id = p_segment;
END$$

CREATE PROCEDURE SettleConsumer(IN p_trade INT, IN p_segment INT)
BEGIN
    DECLARE v_price DECIMAL(20,6);
    SELECT price INTO v_price FROM market WHERE segment_id = p_segment;
    UPDATE consumer_settlement SET amount = ROUND(quantity * v_price, 6)
    WHERE trade_id = p_trade AND segment_id = p_segment;
END$$

CREATE PROCEDURE RefreshRevenue(IN p_segment INT)
BEGIN
    DECLARE v_producer DECIMAL(30,6);
    DECLARE v_consumer DECIMAL(30,6);
    SELECT COALESCE(SUM(amount), 0) INTO v_producer
    FROM producer_settlement WHERE segment_id = p_segment;
    SELECT COALESCE(SUM(amount), 0) INTO v_consumer
    FROM consumer_settlement WHERE segment_id = p_segment;
    UPDATE revenue SET producer_amount = v_producer, consumer_amount = v_consumer
    WHERE segment_id = p_segment;
END$$

CREATE PROCEDURE RefreshVolumeStats(IN p_segment INT)
BEGIN
    UPDATE volume_stats SET doubled_volume = observed_volume * 2
    WHERE segment_id = p_segment;
END$$

-- Same row, independent columns: tests conservative whole-row reconstruction.
CREATE PROCEDURE CopyMarketVolume(IN p_segment INT)
BEGIN
    UPDATE market SET volume_copy = volume WHERE segment_id = p_segment;
END$$
DELIMITER ;
