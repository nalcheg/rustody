INSERT INTO networks (id, name)
VALUES ('evm', 'EVM'),
       ('tron', 'TRON'),
       ('btc', 'Bitcoin'),
       ('btc-testnet', 'Bitcoin Testnet'),
       ('btc-regtest', 'Bitcoin Regtest'),
       ('ltc', 'Litecoin'),
       ('ltc-testnet', 'Litecoin Testnet'),
       ('ltc-regtest', 'Litecoin Regtest'),
       ('doge', 'Dogecoin'),
       ('doge-testnet', 'Dogecoin Testnet'),
       ('doge-regtest', 'Dogecoin Regtest')
ON CONFLICT (id) DO UPDATE
SET name = EXCLUDED.name;

INSERT INTO chains (id, network_id, name)
VALUES ('btc', 'btc', 'Bitcoin'),
       ('btc-testnet3', 'btc-testnet', 'Bitcoin Testnet3'),
       ('btc-testnet4', 'btc-testnet', 'Bitcoin Testnet4'),
       ('btc-regtest', 'btc-regtest', 'Bitcoin Regtest'),
       ('ltc', 'ltc', 'Litecoin'),
       ('ltc-testnet', 'ltc-testnet', 'Litecoin Testnet'),
       ('ltc-regtest', 'ltc-regtest', 'Litecoin Regtest'),
       ('doge', 'doge', 'Dogecoin'),
       ('doge-testnet', 'doge-testnet', 'Dogecoin Testnet'),
       ('doge-regtest', 'doge-regtest', 'Dogecoin Regtest'),
       ('eth', 'evm', 'Ethereum'),
       ('eth-sepolia', 'evm', 'Ethereum Sepolia'),
       ('arb', 'evm', 'Arbitrum One'),
       ('arb-sepolia', 'evm', 'Arbitrum Sepolia'),
       ('polygon', 'evm', 'Polygon'),
       ('polygon-amoy', 'evm', 'Polygon Amoy'),
       ('tron', 'tron', 'TRON Mainnet'),
       ('tron-nile', 'tron', 'TRON Nile Testnet')
ON CONFLICT (id) DO UPDATE
SET network_id = EXCLUDED.network_id,
    name = EXCLUDED.name;

INSERT INTO assets (id, chain_id, contract_address, symbol, decimals)
VALUES ('eth', 'eth', NULL, 'ETH', 18),
       ('eth', 'eth-sepolia', NULL, 'ETH', 18),
       ('eth', 'arb', NULL, 'ETH', 18),
       ('eth', 'arb-sepolia', NULL, 'ETH', 18),
       ('pol', 'polygon', NULL, 'POL', 18),
       ('pol', 'polygon-amoy', NULL, 'POL', 18),
       ('btc', 'btc', NULL, 'BTC', 8),
       ('btc', 'btc-testnet3', NULL, 'BTC', 8),
       ('btc', 'btc-testnet4', NULL, 'BTC', 8),
       ('btc', 'btc-regtest', NULL, 'BTC', 8),
       ('ltc', 'ltc', NULL, 'LTC', 8),
       ('ltc', 'ltc-testnet', NULL, 'LTC', 8),
       ('ltc', 'ltc-regtest', NULL, 'LTC', 8),
       ('doge', 'doge', NULL, 'DOGE', 8),
       ('doge', 'doge-testnet', NULL, 'DOGE', 8),
       ('doge', 'doge-regtest', NULL, 'DOGE', 8),
       ('trx', 'tron', NULL, 'TRX', 6),
       ('trx', 'tron-nile', NULL, 'TRX', 6),
       ('usdt', 'tron', 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t', 'USDT', 6),
       ('usdt', 'tron-nile', 'TXYZopYRdj2D9XRtbG411XZZ3kM5VkAeBf', 'USDT', 6),
       ('mtk000', 'eth-sepolia', '0x65F1C26Ee920606D3A1Fd492A0628A22b99226EB', 'MTK000', 18)
ON CONFLICT (id, chain_id) DO UPDATE
SET contract_address = EXCLUDED.contract_address,
    symbol = EXCLUDED.symbol,
    decimals = EXCLUDED.decimals;
