INSERT INTO networks (id, name)
VALUES ('btc', 'Bitcoin'),
       ('doge', 'Dogecoin'),
       ('evm', 'EVM'),
       ('tron', 'TRON')
ON CONFLICT (id) DO UPDATE
SET name = EXCLUDED.name;

INSERT INTO chains (id, network_id, name)
VALUES ('btc', 'btc', 'Bitcoin'),
       ('btc-testnet3', 'btc', 'Bitcoin Testnet3'),
       ('btc-testnet4', 'btc', 'Bitcoin Testnet4'),
       ('doge', 'doge', 'Dogecoin'),
       ('doge-testnet', 'doge', 'Dogecoin Testnet'),
       ('eth', 'evm', 'Ethereum'),
       ('eth-sepolia', 'evm', 'Ethereum Sepolia'),
       ('polygon', 'evm', 'Polygon'),
       ('polygon-amoy', 'evm', 'Polygon Amoy'),
       ('tron', 'tron', 'TRON'),
       ('tron-nile', 'tron', 'TRON Nile')
ON CONFLICT (id) DO UPDATE
SET network_id = EXCLUDED.network_id,
    name = EXCLUDED.name;

INSERT INTO assets (id, chain_id, contract_address, symbol, decimals)
VALUES ('eth', 'eth', NULL, 'ETH', 18),
       ('eth', 'eth-sepolia', NULL, 'ETH', 18),
       ('pol', 'polygon', NULL, 'POL', 18),
       ('pol', 'polygon-amoy', NULL, 'POL', 18),
       ('btc', 'btc', NULL, 'BTC', 8),
       ('btc', 'btc-testnet3', NULL, 'BTC', 8),
       ('btc', 'btc-testnet4', NULL, 'BTC', 8),
       ('doge', 'doge', NULL, 'DOGE', 8),
       ('doge', 'doge-testnet', NULL, 'DOGE', 8),
       ('trx', 'tron', NULL, 'TRX', 6),
       ('trx', 'tron-nile', NULL, 'TRX', 6),
       ('mtk000', 'eth-sepolia', '0x65F1C26Ee920606D3A1Fd492A0628A22b99226EB', 'MTK000', 18)
ON CONFLICT (id, chain_id) DO UPDATE
SET contract_address = EXCLUDED.contract_address,
    symbol = EXCLUDED.symbol,
    decimals = EXCLUDED.decimals;
