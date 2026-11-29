"""
The PRIME-DE collections (`collection.Collection`), data only.

Facts are from the INDI pages of the collections
(`https://fcon_1000.projects.nitrc.org/indi/PRIME/<page>`) and from the
listings of their archives. `COLLECTIONS` maps each site to its
declaration; `dataset.py` makes one dataset of each (`bx prime-<site>`).
"""
from brainspresso.datasets.indi.prime.collection import Collection, Phenotype

__all__ = ["COLLECTIONS", "ECNU", "ECNU_CHEN"]

_NC = "CC-BY-NC-SA-4.0"
_ECNU_ETHICS = (
    "Approved by the University Committee on Animal Research Protection "
    "of East China Normal University",
)

ECNU = Collection(
    site="ecnu",
    title="East China Normal University (Kwok)",
    page="ecnu.html",
    archives=("ecnu.tar.gz",),
    wrapper="site-ecnu",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold", "dwi"),
    summary=(
        "Anatomical (T1w, T2w), resting-state functional and "
        "diffusion-weighted MRI of 4 anaesthetised rhesus macaques, "
        "scanned at the Shanghai Key Laboratory of Magnetic Resonance of "
        "East China Normal University. The INDI page also lists MR "
        "spectroscopy, which the archive does not hold."
    ),
    sample="4 monkeys, 32-45 months, 3.70-4.68 kg, all male",
    scanner="Siemens Trio 3 T, surface coil",
    investigators=("Sze Chai Kwok", "Yong-di Zhou"),
    acknowledgements=(
        "Data were acquired at the Shanghai Key Laboratory of Magnetic "
        "Resonance at ECNU. Data were collected and deposited by Qun Ye, "
        "Lei Wang, Yudian Cai, and Shuzhen Zuo."
    ),
    funding=(
        "Ministry of Education of PRC Humanities and Social Sciences "
        "Research Grant 16YJC190006",
        "STCSM Shanghai Pujiang Program 16PJ1402800",
        "STCSM Natural Science Foundation of Shanghai 16ZR1410200",
        "National Key Fundamental Research (973) Program of China Grant "
        "2013CB329501",
    ),
    ethics=_ECNU_ETHICS,
    phenotypes=(Phenotype(
        file="ecnu-kwok.csv",
        sha256="67e415cc647e2c2b7494c0b3b79e3157"
               "622c664870e4ec60b314e9472f682d94",
        id="Subject ID",
        columns={"age": "Age (years)", "weight": "Weight (kg)",
                 "sex": "Sex"},
    ),),
)

ECNU_CHEN = Collection(
    site="ecnu-chen",
    title="East China Normal University (Chen)",
    page="ecnu2.html",
    archives=("ecnu-chen.tar.gz",),
    wrapper="site-ecnu-chen",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w",),
    summary=(
        "Anatomical MRI (T1w) of 10 anaesthetised rhesus macaques, scanned "
        "at the Shanghai Key Laboratory of Magnetic Resonance of East "
        "China Normal University. Other subjects than those of the Kwok "
        "collection (`prime-ecnu`)."
    ),
    sample="10 monkeys, 53-96 months, 5.5-10 kg, all male",
    scanner="Siemens Trio 3 T, surface coil",
    investigators=("Aihua Chen",),
    acknowledgements=(
        "Data acquired at the Shanghai Key Laboratory of Magnetic "
        "Resonance at ECNU. Data collected and deposited by Yingying "
        "Zhang, Mengmeng Shao, Ziqi Wu, Bin Zhao, Jing Jia, Fu Zeng, Zhen "
        "Puyang."
    ),
    funding=(
        "National Natural Science Foundation of China (No.31371029 and "
        "No.31571121)",
        "Innovation Program of Shanghai Municipal Education Commission "
        "(No.14ZZ051, No.20130076120021, No.15JC1400104, and "
        "No.16JC1400100)",
    ),
    ethics=_ECNU_ETHICS,
    aliases=("ecnu2",),
    defaults={"sex": "M"},
    column_notes={"sex": (
        'Every subject: the INDI page of the collection says "Sex '
        'distribution: All male" '
        "(https://fcon_1000.projects.nitrc.org/indi/PRIME/ecnu2.html)")},
)

#: site -> collection
COLLECTIONS: dict[str, Collection] = {
    c.site: c for c in (ECNU, ECNU_CHEN)
}
