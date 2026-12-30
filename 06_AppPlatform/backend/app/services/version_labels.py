"""Display a supplied trim when the export only names the powertrain."""
import pandas as pd


def version_labels(versions: pd.Series, trims: pd.Series | None) -> pd.Series:
    labels = versions.astype("string").fillna("").str.strip()
    labels = labels.mask(labels.str.lower().isin({"?", "-", "nan", "none", "null", "<na>"}), "")
    generic = labels.str.upper().isin({"", "BEV", "PHEV", "HEV", "MHEV", "ICE", "EV", "FCEV"})
    if not generic.any():
        return labels
    base = labels[generic]
    detail = pd.Series("Unspecified version", index=base.index)
    if trims is not None:
        trim = trims[generic].astype("string").fillna("").str.strip()
        known = ~trim.str.lower().isin({"", "?", "-", "nan", "none", "null", "<na>"}) & trim.str.upper().ne(base.str.upper())
        detail.loc[known] = trim[known]
    labels.loc[generic] = (base + " · ").where(base.ne(""), "") + detail
    return labels
