)]
    Reader,
    /// An aggregate's own error, with its kind and message (`Acc.step` in
    /// `lean/Logq/Aggregate.lean` for `InvalidType`).
    #[error(