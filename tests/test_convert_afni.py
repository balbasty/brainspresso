"""
AFNI datasets to NIfTI (`convert/afni.py`), on synthetic HEAD/BRIK pairs
written by hand (`afni_utils`: nibabel does not write AFNI).
"""

import io

import nibabel as nib
import numpy as np
import pytest
from afni_utils import afni_dataset, label_table_niml, write_dataset

from brainspresso.convert import (
    CONVERTERS,
    Convert,
    ConvertError,
    convert,
    sources_of,
)
from brainspresso.convert.afni import (
    afni_image,
    afni_to_nifti,
    ijk_to_dicom,
    label_table,
    pair,
    parse_head,
    sources,
    statistics,
    volume_labels,
    xform_code,
)

#: A 32-volume stats map like those of PRIME-DE georgetown (3dREMLfit)
LABELS = ["Full_R^2", "Full_Fstat", "self#0_Coef", "self#0_Tstat"]
STATAUX = [0, 7, 2, 2.0, 513.5, 1, 4, 2, 4.0, 1027.0, 3, 3, 1, 1027.0]
#: An atlas table with what nibabel cannot read: blank lines, quotes
TABLE = {2: "8Bm", 11: "24a'", 224: "Ri"}


def stats_data():
    rng = np.random.default_rng(0)
    return rng.normal(size=(4, 5, 3, 4)).astype(np.float32)


def test_stats_map(tmp_path):
    """A 4D float map: data, labels, statistics, affine as nibabel's"""
    data = stats_data()
    head = write_dataset(
        tmp_path,
        "Do_Stats",
        data,
        labels=LABELS,
        stataux=STATAUX,
        delta=(-1.5, -1.5, 1.5),
        origin=(50.0, 60.0, -10.0),
        orient=(0, 3, 4),
    )
    out = afni_to_nifti(head, tmp_path / "stats.nii.gz")
    img = nib.load(tmp_path / "stats.nii.gz")
    assert img.shape == data.shape and img.get_data_dtype() == np.float32
    assert np.array_equal(np.asarray(img.dataobj), data)
    reference = nib.load(head)  # (nibabel reads this one)
    assert np.allclose(img.affine, reference.affine)
    assert np.allclose(out.affine, reference.affine)
    assert img.header["sform_code"] == img.header["qform_code"] == 1
    assert img.header.get_xyzt_units()[0] == "mm"
    info = parse_head(head.read_bytes())
    assert (
        volume_labels(info) == LABELS == reference.header.get_volume_labels()
    )
    assert statistics(info) == [
        {
            "code": 7,
            "statistic": "beta",
            "parameters": [2.0, 513.5],
            "parameter_names": ["a", "b"],
        },
        {
            "code": 4,
            "statistic": "F",
            "parameters": [4.0, 1027.0],
            "parameter_names": [
                "numerator degrees of freedom",
                "denominator degrees of freedom",
            ],
        },
        None,
        {
            "code": 3,
            "statistic": "t",
            "parameters": [1027.0],
            "parameter_names": ["degrees of freedom"],
        },
    ]


def test_atlas_with_a_label_table(tmp_path):
    """The `ATLAS_LABEL_TABLE` that nibabel rejects (blank lines in a
    string): read here, its values and structures parsed (a quote in a
    name), the image a 3D uint8 of the values; `.BRIK.gz`"""
    data = np.zeros((4, 4, 4), np.uint8)
    data[0, 0, 0], data[1, 2, 3], data[3, 3, 3] = 2, 11, 224
    head = write_dataset(tmp_path, "Do_AtlasSegm", data, table=TABLE, gz=True)
    assert pair(head)[1].name == "Do_AtlasSegm+orig.BRIK.gz"
    with pytest.raises(Exception):
        nib.load(head)
    info = parse_head(head.read_bytes())
    assert label_table(info) == sorted(TABLE.items())
    img = afni_to_nifti(head, tmp_path / "dseg.nii.gz")
    assert img.shape == (4, 4, 4) and img.get_data_dtype() == np.uint8
    assert np.array_equal(
        np.asarray(nib.load(tmp_path / "dseg.nii.gz").dataobj), data
    )
    assert volume_labels(info) == ["#0"] and statistics(info) == [None]


def test_single_brick_is_3d_and_dtypes(tmp_path):
    for dtype in (np.uint8, np.int16, np.float32):
        data = np.arange(24, dtype=dtype).reshape(2, 3, 4)
        head = write_dataset(
            tmp_path / np.dtype(dtype).name, "Ra_Anatom", data
        )
        img = afni_to_nifti(head, tmp_path / f"{np.dtype(dtype)}.nii")
        assert img.shape == (2, 3, 4) and img.get_data_dtype() == dtype
        assert np.array_equal(np.asarray(img.dataobj), data)


def test_scaled_sub_bricks(tmp_path):
    """`BRICK_FLOAT_FACS`: one factor for every sub-brick, the stored
    data type and the NIfTI scale; factors that differ, float32 (NIfTI
    has one scale); `afni_image` reads the data as stored"""
    data = np.ones((2, 2, 2, 2), np.int16)
    head = write_dataset(
        tmp_path / "a", "x", data, extra={"BRICK_FLOAT_FACS": [0.5, 2.0]}
    )
    afni_to_nifti(head, tmp_path / "x.nii.gz")
    img = nib.load(tmp_path / "x.nii.gz")
    assert img.get_data_dtype() == np.float32
    values = np.asarray(img.dataobj)
    assert values[..., 0].max() == 0.5 and values[..., 1].max() == 2.0
    image = afni_image(head, head.with_name("x+orig.BRIK"), "x")
    assert np.asarray(image.dataobj).dtype == np.int16
    same = write_dataset(
        tmp_path / "b", "x", data, extra={"BRICK_FLOAT_FACS": [0.25, 0.25]}
    )
    afni_to_nifti(same, tmp_path / "y.nii.gz")
    img = nib.load(tmp_path / "y.nii.gz")
    assert img.get_data_dtype() == np.int16
    assert img.dataobj.slope == 0.25
    assert np.allclose(np.asarray(img.dataobj), 0.25)
    plain = write_dataset(tmp_path / "c", "x", data)
    afni_to_nifti(plain, tmp_path / "z.nii.gz")
    img = nib.load(tmp_path / "z.nii.gz")
    assert img.get_data_dtype() == np.int16
    assert np.isnan(img.header["scl_slope"]) or img.header["scl_slope"] in (
        0,
        1,
    )


@pytest.mark.parametrize(
    "scene,space,code",
    [
        (0, "ORIG", 1),
        (1, "ACPC", 2),
        (2, "TLRC", 3),
        (2, "MNI", 4),
        (2, "MNI_ANAT", 4),
        (2, "NMT2", 5),
        (None, "ORIG", 1),
        (None, "D99", 5),
        (None, "", 1),
    ],
)
def test_xform_code_of_the_view(tmp_path, scene, space, code):
    """sform/qform code from the view (`SCENE_DATA[0]`, else
    `TEMPLATE_SPACE`): +orig scanner, +acpc aligned, +tlrc Talairach,
    MNI, or another template"""
    extra = {"TEMPLATE_SPACE": space}
    if scene is not None:
        extra["SCENE_DATA"] = [scene, 2, 0, -999, -999, -999, -999, -999]
    head = write_dataset(tmp_path, "x", stats_data(), extra=extra)
    assert xform_code(parse_head(head.read_bytes())) == code
    img = afni_to_nifti(head, tmp_path / "x.nii")
    assert img.header["sform_code"] == img.header["qform_code"] == code


def test_matrix_from_orientation(tmp_path):
    """A header without `IJK_TO_DICOM_REAL`: the matrix of its
    orientation, origin and deltas (as AFNI writes it)"""
    data = stats_data()
    options = dict(
        delta=(0.5, -0.5, 0.5), origin=(-32.5, 30.5, -13.5), orient=(0, 2, 4)
    )
    with_matrix = write_dataset(tmp_path / "a", "x", data, **options)
    without = write_dataset(tmp_path / "b", "x", data, matrix=False, **options)
    assert (
        ijk_to_dicom(parse_head(with_matrix.read_bytes()))
        == parse_head(with_matrix.read_bytes())["IJK_TO_DICOM_REAL"]
    )
    a = afni_to_nifti(with_matrix, tmp_path / "a.nii")
    b = afni_to_nifti(without, tmp_path / "b.nii")
    assert np.allclose(a.affine, b.affine)
    with pytest.raises(ConvertError, match="ORIENT_SPECIFIC"):
        ijk_to_dicom(
            {
                "ORIENT_SPECIFIC": [0, 1, 4],
                "DELTA": [1, 1, 1],
                "ORIGIN": [0, 0, 0],
            }
        )


def test_in_memory_and_by_extension(tmp_path):
    """Bytes or file objects (members of an archive); `convert` and the
    `Convert` action find the converter and the BRIK by the extension"""
    files = afni_dataset("x", stats_data(), labels=LABELS)
    head, brik = files["x+orig.HEAD"], files["x+orig.BRIK"]
    img = afni_image(io.BytesIO(head), brik, "x")
    assert img.shape == (4, 5, 3, 4)
    afni_to_nifti(head, tmp_path / "x.nii.gz", brik=io.BytesIO(brik))
    with pytest.raises(TypeError):
        afni_to_nifti(head, tmp_path / "y.nii.gz")
    path = write_dataset(tmp_path, "x", stats_data())
    assert ".head" in CONVERTERS and ".brik" in CONVERTERS
    assert (
        sources_of(path)
        == sources(path)
        == [path, path.with_name("x+orig.BRIK")]
    )
    assert sources(path.with_name("x+orig.BRIK")) == [
        path.with_name("x+orig.BRIK"),
        path,
    ]
    convert(path, tmp_path / "z.nii.gz")
    assert nib.load(tmp_path / "z.nii.gz").shape == (4, 5, 3, 4)
    assert Convert(path, tmp_path / "w.nii.gz").source == path


@pytest.mark.parametrize(
    "head,match",
    [
        (b"not a header", "not an AFNI header"),
        (
            b"\ntype = integer-attribute\nname = DATASET_RANK\ncount = 8\n 3 "
            b"1\n",
            "2 values for 8",
        ),
        (
            b"\ntype = float-attribute\nname = DELTA\ncount = 3\n 1 x 1\n",
            "not a list of floats",
        ),
        (
            b"\ntype = string-attribute\nname = TYPESTRING\ncount = "
            b"5\n'3DIM\n",
            "no end",
        ),
        (
            b"\ntype = string-attribute\nname = TYPESTRING\ncount = "
            b"5\nX'3DIM~\n",
            "does not start with a quote",
        ),
        (
            b"\ntype = string-attribute\nname = TYPESTRING\ncount = "
            b"5\n'3DIM~\n",
            "no DATASET_RANK",
        ),
    ],
)
def test_corrupt_headers(tmp_path, head, match):
    """`ConvertError` with the name of the file; nothing written"""
    (tmp_path / "x+orig.HEAD").write_bytes(head)
    (tmp_path / "x+orig.BRIK").write_bytes(b"\0" * 8)
    with pytest.raises(ConvertError, match=match) as e:
        afni_to_nifti(tmp_path / "x+orig.HEAD", tmp_path / "x.nii")
    assert str(e.value).startswith("x+orig.HEAD: ")
    assert not (tmp_path / "x.nii").exists()


def test_truncated_or_corrupt_data(tmp_path):
    files = afni_dataset("x", stats_data())
    with pytest.raises(ConvertError, match="truncated data"):
        afni_image(files["x+orig.HEAD"], files["x+orig.BRIK"][:-4], "x")
    with pytest.raises(ConvertError, match="x: cannot be read"):
        afni_image(files["x+orig.HEAD"], b"\x1f\x8bnot gzip", "x")
    with pytest.raises(ConvertError):
        afni_to_nifti(
            write_dataset(tmp_path, "y", stats_data()).with_name(
                "missing+orig.HEAD"
            ),
            tmp_path / "y.nii",
        )


def test_bad_tables():
    """Truncated `BRICK_STATAUX`, a sub-brick it does not have; an atlas
    table without values, or a value twice"""
    with pytest.raises(ConvertError, match="truncated"):
        statistics({"DATASET_RANK": [3, 2], "BRICK_STATAUX": [0, 3]})
    with pytest.raises(ConvertError, match="sub-brick 5"):
        statistics({"DATASET_RANK": [3, 2], "BRICK_STATAUX": [5, 3, 1, 10]})
    assert statistics(
        {"DATASET_RANK": [3, 1], "BRICK_STATAUX": [0, 42, 0]}
    ) == [{"code": 42, "statistic": "code 42", "parameters": []}]
    with pytest.raises(ConvertError, match="without VAL"):
        label_table({"ATLAS_LABEL_TABLE": '<ATLAS_POINT STRUCT="a" />'})
    with pytest.raises(ConvertError, match="twice"):
        label_table({"ATLAS_LABEL_TABLE": label_table_niml({1: "a"}) * 2})
    with pytest.raises(ConvertError, match="not an integer"):
        label_table(
            {"ATLAS_LABEL_TABLE": '<ATLAS_POINT STRUCT="a" VAL="x" />'}
        )
    assert label_table({}) == []
    assert volume_labels({"DATASET_RANK": [3, 3], "BRICK_LABS": "a~~c"}) == [
        "a",
        "#1",
        "c",
    ]


@pytest.mark.parametrize(
    "call",
    [
        lambda: statistics(
            {"DATASET_RANK": [3, 2], "BRICK_STATAUX": [0, 3, 1e400, 1]},
            "f.HEAD",
        ),
        lambda: statistics({"DATASET_RANK": [3, "x"]}, "f.HEAD"),
        lambda: statistics(
            {"DATASET_RANK": [3, 2], "BRICK_STATAUX": [0, 3, -1]}, "f.HEAD"
        ),
        lambda: volume_labels({"DATASET_RANK": ["x", "y"]}, "f.HEAD"),
        lambda: volume_labels({"DATASET_RANK": [3, 0]}, "f.HEAD"),
        lambda: label_table(
            {"ATLAS_LABEL_TABLE": label_table_niml({1: "a"}) * 2}, "f.HEAD"
        ),
        lambda: ijk_to_dicom(
            {
                "ORIENT_SPECIFIC": "abc",
                "DELTA": [1, 1, 1],
                "ORIGIN": [0, 0, 0],
            },
            "f.HEAD",
        ),
        lambda: ijk_to_dicom(
            {"DELTA": [1, 1, 1], "ORIGIN": [0, 0, 0]}, "f.HEAD"
        ),
    ],
)
def test_malformed_headers_name_the_file(call):
    """Malformed attributes: a `ConvertError` that names the file (the
    contract of `convert.base`), never another error"""
    with pytest.raises(ConvertError) as e:
        call()
    assert str(e.value).startswith("f.HEAD: ")


def test_malformed_orientation_in_a_dataset(tmp_path):
    """A header without a matrix whose orientation is text: an error of
    the dataset, naming it"""
    head = write_dataset(
        tmp_path,
        "x",
        stats_data(),
        matrix=False,
        extra={"ORIENT_SPECIFIC": "RAI"},
    )
    with pytest.raises(ConvertError, match="^x[+]orig.HEAD: "):
        afni_to_nifti(head, tmp_path / "x.nii")
