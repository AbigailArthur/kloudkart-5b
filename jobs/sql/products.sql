-- The 26 catalogue products of cohort_1, exactly as event_generator.py builds
-- them (_build_catalogue): ids from 9001 in CATEGORIES order, each price drawn
-- with random.Random("kloudkart::cohort_1").uniform over its category's PRICES
-- range. Another cohort has other prices: regenerate this file for it.
-- Cross-check: the 8 prices that appear in the feed on rows cut before their
-- currency (profile N13, F13) equal the prices below. Safe to run again.

INSERT INTO product (product_id, category, unit_price_ghs) VALUES
    (9001, 'Phones and Accessories', 2458.68),   -- Tecno Spark 20
    (9002, 'Phones and Accessories', 176.73),   -- Infinix Hot 40
    (9003, 'Phones and Accessories', 680.72),   -- Oraimo Power Bank
    (9004, 'Phones and Accessories', 1221.25),   -- Samsung A15
    (9005, 'Phones and Accessories', 2215.37),   -- Silicone Case
    (9006, 'Phones and Accessories', 1756.71),   -- USB-C Fast Charger
    (9007, 'Phones and Accessories', 1033.50),   -- Screen Protector
    (9008, 'Phones and Accessories', 2702.68),   -- itel A60
    (9009, 'Appliances', 2245.47),   -- Nasco Blender
    (9010, 'Appliances', 1987.63),   -- Midea Fan 16in
    (9011, 'Appliances', 5386.81),   -- Binatone Kettle
    (9012, 'Appliances', 5647.11),   -- Hisense Chest Freezer
    (9013, 'Appliances', 6083.35),   -- Bruhm Microwave
    (9014, 'Appliances', 2435.47),   -- LG Washing Machine
    (9015, 'Fashion', 332.13),   -- Ankara Dress
    (9016, 'Fashion', 293.61),   -- Leather Sandals
    (9017, 'Fashion', 274.83),   -- Denim Jacket
    (9018, 'Fashion', 466.18),   -- Kente Stole
    (9019, 'Fashion', 299.11),   -- Canvas Sneakers
    (9020, 'Fashion', 171.18),   -- Cotton Shirt
    (9021, 'Groceries', 115.93),   -- Frytol Oil 5L
    (9022, 'Groceries', 42.09),   -- Perfumed Rice 25kg
    (9023, 'Groceries', 283.55),   -- Voltic Water 750ml
    (9024, 'Groceries', 254.35),   -- Fanmilk Yoghurt
    (9025, 'Groceries', 300.94),   -- Milo 800g
    (9026, 'Groceries', 193.45)   -- Gino Tomato Paste
ON CONFLICT (product_id) DO UPDATE
    SET category = EXCLUDED.category, unit_price_ghs = EXCLUDED.unit_price_ghs;
