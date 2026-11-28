ALTER TABLE cleat_job
    ADD COLUMN args_ciphertext bytea,
    ADD COLUMN args_nonce bytea,
    ADD COLUMN args_digest bytea,
    ADD COLUMN kem_param text,
    ADD COLUMN kem_key_id text,
    ADD COLUMN kem_ciphertext bytea,
    ADD COLUMN sig_param text,
    ADD COLUMN sig_key_id text,
    ADD COLUMN signature bytea,
    ADD COLUMN unique_key bytea,
    ADD COLUMN unique_fingerprint bytea,
    ADD COLUMN unique_states bit(8);

ALTER TABLE cleat_job
    ADD CONSTRAINT cleat_job_args_profile CHECK (
        (
            args IS NOT NULL
            AND args_ciphertext IS NULL
            AND args_nonce IS NULL
            AND kem_ciphertext IS NULL
            AND kem_param IS NULL
            AND kem_key_id IS NULL
            AND signature IS NULL
            AND sig_param IS NULL
            AND sig_key_id IS NULL
        )
        OR
        (
            args IS NULL
            AND args_ciphertext IS NOT NULL
            AND args_nonce IS NOT NULL
            AND kem_ciphertext IS NOT NULL
            AND kem_param IS NOT NULL
            AND kem_key_id IS NOT NULL
            AND signature IS NOT NULL
            AND sig_param IS NOT NULL
            AND sig_key_id IS NOT NULL
        )
    );

CREATE UNIQUE INDEX cleat_job_unique_key ON cleat_job (unique_key) WHERE unique_key IS NOT NULL;
