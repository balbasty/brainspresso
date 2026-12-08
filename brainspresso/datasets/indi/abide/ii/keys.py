"""Keys of ABIDE-II (`--keys`; the roast keys are `roaster.KEYS`)."""

allkeys: dict = {
    "all": {
        "meta": {"pheno"},
        "raw": {
            "mri": {
                "anat": {"T1w", "T2w", "FLAIR"},  # T2w: UCLA hi-res
                "func": {"bold": {"rest"}},
                "dwi": {"dti"},
                "fmap": {},                       # NYU (of the DWI)
            },
        },
    }
}
