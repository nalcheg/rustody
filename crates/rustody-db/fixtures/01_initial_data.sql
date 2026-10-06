INSERT INTO networks (id, name)
VALUES ('btc', 'Bitcoin'),
       ('evm', 'EVM'),
       ('tron', 'TRON')
ON CONFLICT (id) DO UPDATE
SET name = EXCLUDED.name;

INSERT INTO chains (id, network_id, name)
VALUES ('btc', 'btc', 'Bitcoin'),
       ('btc-testnet3', 'btc', 'Bitcoin Testnet3'),
       ('btc-testnet4', 'btc', 'Bitcoin Testnet4'),
       ('eth', 'evm', 'Ethereum'),
       ('eth-sepolia', 'evm', 'Ethereum Sepolia'),
       ('polygon', 'evm', 'Polygon'),
       ('polygon-amoy', 'evm', 'Polygon Amoy'),
       ('tron-nile', 'tron', 'TRON Nile')
ON CONFLICT (id) DO UPDATE
SET network_id = EXCLUDED.network_id,
    name = EXCLUDED.name;

INSERT INTO assets (id, chain_id, asset_type, address, symbol, decimals)
VALUES ('eth:eth', 'eth', 'native', 'native', 'ETH', 18),
       ('eth-sepolia:eth', 'eth-sepolia', 'native', 'native', 'ETH', 18),
       ('polygon:pol', 'polygon', 'native', 'native', 'POL', 18),
       ('polygon-amoy:pol', 'polygon-amoy', 'native', 'native', 'POL', 18),
       ('btc:btc', 'btc', 'native', 'native', 'BTC', 8),
       ('tron-nile:trx', 'tron-nile', 'native', 'native', 'TRX', 6)
ON CONFLICT (id) DO UPDATE
SET chain_id = EXCLUDED.chain_id,
    asset_type = EXCLUDED.asset_type,
    address = EXCLUDED.address,
    symbol = EXCLUDED.symbol,
    decimals = EXCLUDED.decimals;
