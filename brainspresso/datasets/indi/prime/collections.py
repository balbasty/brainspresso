"""
The PRIME-DE collections (`collection.Collection`), data only.

Facts are from the INDI pages of the collections
(`https://fcon_1000.projects.nitrc.org/indi/PRIME/<page>`), the table of
collections of the PRIME-DE page (modalities), the tables of the pages
(`packages/brainspresso-data-nc/pages/`, verbatim) and from the
listings of their archives (`tests/data/prime/<site>.txt`). The pilots
(`ecnu`, `ecnu-chen`) and `rochester` were checked on full listings; the
other collections on the first 32 MB of their archive only (the first
4 MB of three of its parts for `uwmadison`; the first members:
a maintainer's full listing, an archive index, settles the rest), as the
comment of each declaration says ("Sampled"): their rename rules are those
of the sampled members plus the generic repairs (`bids.repair`), and keys
that the sample does not show come from the modalities of the page.
`COLLECTIONS` maps each site to its declaration; `dataset.py` makes one
dataset of each (`bx prime-<site>`).
"""

from brainspresso.datasets.indi.prime.collection import (
    ANY,
    FILES,
    INDI_PAGES,
    AfniOutput,
    Citation,
    Collection,
    Derivative,
    Phenotype,
)

__all__ = [
    "AMU",
    "CALTECH",
    "COLLECTIONS",
    "ECNU",
    "ECNU_CHEN",
    "ION",
    "ISCMJ",
    "LYON",
    "MADI700",
    "MCGILL",
    "MOUNTSINAI_P",
    "MOUNTSINAI_S",
    "NEUROSPIN",
    "NEWCASTLE",
    "NIN",
    "NKI",
    "OHSU",
    "OXFORD_PM",
    "PRINCETON",
    "ROCHESTER",
    "ROCKEFELLER",
    "SBRI",
    "UCDAVIS",
    "UMINN",
    "UTRECHT",
    "UWMADISON",
    "UWO",
    # P9, P10
    "CARMEN_LYON",
    "GEORGETOWN",
    "NIMH",
    "NIMH_CT",
    "OXFORD",
    "UCDAVIS_AMARAL",
]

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
    phenotypes=(
        Phenotype(
            file="ecnu-kwok.csv",
            sha256="67e415cc647e2c2b7494c0b3b79e3157"
            "622c664870e4ec60b314e9472f682d94",
            id="Subject ID",
            columns={
                "age": "Age (years)",
                "weight": "Weight (kg)",
                "sex": "Sex",
            },
        ),
    ),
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
    column_notes={
        "sex": (
            'Every subject: the INDI page of the collection says "Sex '
            'distribution: All male" '
            "(https://fcon_1000.projects.nitrc.org/indi/PRIME/ecnu2.html)"
        )
    },
)

# ----------------------------------------------------------------------
#   Batch A: public single-archive collections with a page table
# ----------------------------------------------------------------------
#
# Each "Sampled" comment says what the first 32 MB of the archive showed
# (`tests/data/prime/<site>.txt`); the rest is from the INDI page.

#: A missing value of a page table (`NA`)
_NA = {"NA": ""}
_MSSM_ACK = (
    "We thank Lazar Fleysher, Rafael O'Halloran, Prantik Kundu, Junqian "
    "Xu, Ronald Primm, Ignacio Medel, Pedro Hernandez, Carlos Rodriguez, "
    "Crystal Johnson, and Zahi Fayad for their support."
)
_MSSM_FUNDING = (
    "This data repository was supported by the Icahn School "
    "of Medicine at Mount Sinai.",
)
_MSSM_ETHICS = ("Icahn School of Medicine at Mount Sinai (ISMMS) IACUC",)
_HOUSING = (
    "Housing",
    "Housing of the animal (single, grouped or paired), "
    "as in the table of the INDI page",
)

# Sampled: T1w, T2w, dwi (`dir-AP`) of the first subject; no quirk.
AMU = Collection(
    site="amu",
    title="Aix-Marseille Université",
    page="amu.html",
    archives=("amu.tar.gz",),
    wrapper="site-amu",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "dwi"),
    summary=(
        "Anatomical (T1w, T2w) and diffusion-weighted MRI of 4 "
        "anaesthetised rhesus macaques, scanned at the Institut de "
        "Neurosciences de la Timone (Marseille). The page also lists a "
        "QSM sequence (3D GRE), not seen in the sampled members."
    ),
    sample=(
        "4 monkeys, 7.5-12.5 kg, 3 male, 1 female; from the INDI page: "
        "7-8 years"
    ),
    scanner="Siemens Prisma 3 T, 11 cm loop receive coil",
    investigators=(
        "Thomas Brochier",
        "Pascal Belin",
        "Frédéric Chavanne",
        "Lionel Velly",
        "Clémentine Bodin",
        "Luc Renaud",
        "Marc Martin",
        "Laurence Boes",
        "Julien Sein",
        "Bruno Nazarian",
        "Jean-Luc Anton",
    ),
    acknowledgements=(
        "We gratefully acknowledge the support of French France-Life "
        "Imaging (FLI) and Infrastructures en Biologie Santé et Agronomie "
        "(IBISA)."
    ),
    funding=(
        "Project PRIMAVOICE, PI Belin, French Agence Nationale de la "
        "Recherche",
    ),
    ethics=("Obtained at the local Ethics Committee",),
    phenotypes=(
        Phenotype(
            file="amu.csv",
            sha256="6fe40836ecd9295e24ab1aa19958d5fc"
            "fbe168411d4ecc1c83bca316ffa5d1b1",
            id="Subject ID",
            columns={"weight": "Weight (kg)", "sex": "Sex"},
            extra={
                "date_of_birth": (
                    "DOB",
                    "Date of birth (month/day/year), as in the table of "
                    "the INDI page (no scan date: no age)",
                )
            },
        ),
    ),
)

# Sampled: T1w and bold of the first subject, with the pseudo-entity
# `qcq-SiemensTimTrioAC88` (dropped: the page table gives the scanner of
# each subject). Field maps: from the page.
ION = Collection(
    site="ion",
    title="Institute of Neuroscience",
    page="ion.html",
    archives=("ion.tar.gz",),
    wrapper="site-ion",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "bold", "fmap"),
    summary=(
        "Anatomical (T1w), field map and resting-state functional MRI of 8 "
        "anaesthetised rhesus and cynomolgus macaques, scanned at the "
        "Institute of Neuroscience of the Chinese Academy of Sciences "
        "(Shanghai), with or without a head-only gradient insert (AC88)."
    ),
    sample=(
        "8 monkeys (4 rhesus, 4 cynomolgus), 3.8-5.81 years, 5-10 kg, 7 "
        "male, 1 female"
    ),
    scanner="Siemens Tim Trio 3 T, with or without the head-only gradient "
    "insert AC88; 8-channel phased-array transceiver coils",
    investigators=("Zheng Wang",),
    acknowledgements=(
        "The authors thank Drs. Lawrence Wald, Ravi Menon, John Gore, "
        "Franz Schmitt, Renate Jerecic, Thomas Benner, Kecheng Liu, "
        "Ignacio Vallines, and Hui Liu for their generous help and "
        "contribution to the construction of our custom-tuned "
        "gradient-insert (AC88) 3T MRI facility for nonhuman primate "
        "subjects."
    ),
    funding=(
        "Hundred Talent Program of Chinese Academy of Sciences (Technology) "
        "(Zheng Wang)",
        "Chinese 973 Program (2011CBA00400)",
        "The Strategic Priority Research Program (B) of the Chinese "
        "Academy of Sciences (XDB02030004)",
        "The Outstanding Youth Grant (Hailan Hu)",
    ),
    ethics=(
        "Institutional Animal Care and Use Committee of the Institute of "
        "Neuroscience, and Biomedical Research Ethics Committee, Shanghai "
        "Institutes for Biological Sciences, Chinese Academy of Sciences",
    ),
    citations=(
        Citation(
            "Lv Q, Yang L, Li G, Wang Z, Shen Z, Yu W, Jiang Q, Hou B, Pu J, "
            "Hu H, Wang Z. Large-Scale Persistent Network Reconfiguration "
            "Induced by Ketamine in Anesthetized Monkeys: Relevance to Mood "
            "Disorders. Biol Psychiatry, 2016."
        ),
    ),
    renames=((r"_qcq-[A-Za-z0-9]+(?=_)", ""),),
    phenotypes=(
        Phenotype(
            file="ion.csv",
            sha256="03cdf9917a964da7fb3c6fc5d3f41e3d"
            "c8cfd6a8ef1e0f67ea39229ba326876e",
            id="Subject ID",
            columns={
                "species": "Species",
                "age": "Age (Years)",
                "weight": "Weight (kg)",
                "sex": "Sex",
            },
            extra={
                "scanner": (
                    "Scanner",
                    "Scanner of the subject: Trio (Siemens Tim Trio) or "
                    "AC88 (with the head-only gradient insert AC88)",
                )
            },
        ),
    ),
)

# Sampled: three `acq-mprage_run_<n>_T1w` of the first subject (`run_1`,
# a generic repair). T2w: from the page.
MCGILL = Collection(
    site="mcgill",
    title="McGill University",
    page="mcgill.html",
    archives=("mcgill.tar.gz",),
    wrapper="site-mcgill",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w"),
    summary=(
        "Anatomical MRI (T1w, from an MP2RAGE sequence, and T2w) of 3 "
        "anaesthetised macaques (1 rhesus, 2 cynomolgus), scanned at the "
        "McConnell Brain Imaging Centre of the Montreal Neurological "
        "Institute."
    ),
    sample=(
        "3 monkeys (1 rhesus, 2 cynomolgus), 10-12 years, 4.5-5 kg, 3 female"
    ),
    scanner="Siemens Trio 3 T, custom 8-channel phased-array receive coil",
    investigators=("Kelvin Mok", "David Rudko", "Amir Shmuel"),
    funding=(
        "Brain Canada Foundation and Natural Sciences and Engineering "
        "Research Council of Canada (RGPIN 2015-05103)",
    ),
    ethics=(
        "Animal Care Committees of the Montreal Neurological Institute "
        "and McGill University; animal use protocols 5680 and 5724",
    ),
    phenotypes=(
        Phenotype(
            file="mcgill.csv",
            sha256="6bec469c7e8b33d7ef70bfc25c7a1c64"
            "40b16bd0ceab7f84aae54596973415cd",
            id="Subject ID",
            columns={
                "species": "Species",
                "age": "Age (years)",
                "weight": "Weight (kg)",
                "sex": "Sex",
            },
            values={
                "species": {
                    "Macaca mulatta (Rhesus)": "Macaca mulatta",
                    "Macaca fascicularis (Cynomolgus)": "Macaca fascicularis",
                }
            },
        ),
    ),
)

# Sampled: three T1w and a bold of the first subject; no quirk. T2w,
# field maps and dwi: from the page.
MOUNTSINAI_P = Collection(
    site="mountsinai-p",
    title="Mount Sinai School of Medicine (Philips)",
    page="mssm1.html",
    archives=("mountsinai-P.tar.gz",),
    wrapper="site-mountsinai-P",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold", "fmap", "dwi"),
    summary=(
        "Anatomical, resting-state functional, field map and "
        "diffusion-weighted MRI of 9 anaesthetised rhesus and cynomolgus "
        "macaques, scanned at the Icahn School of Medicine at Mount Sinai "
        "on a Philips scanner."
    ),
    sample=(
        "9 monkeys (8 rhesus, 1 cynomolgus), 3.4-8 years, 4.7-7.42 kg, "
        "8 male, 1 female"
    ),
    scanner="Philips Achieva 3 T, 4-channel phased-array coil",
    investigators=(
        "Paula L. Croxson",
        "Lazar Fleysher",
        "Sean Froudist-Walsh",
    ),
    acknowledgements=_MSSM_ACK,
    funding=_MSSM_FUNDING,
    ethics=_MSSM_ETHICS,
    aliases=("mssm1",),
    citations=(
        Citation(
            "Froudist-Walsh S, et al. The Rhesus Monkey Hippocampus "
            "Critically "
            "Contributes to Scene Memory Retrieval, But Not New Learning. "
            "J Neurosci 38:7800-7808, 2018.",
            "10.1523/JNEUROSCI.0832-18.2018",
        ),
    ),
    phenotypes=(
        Phenotype(
            file="mountsinai-P.csv",
            sha256="9ee9e3264889ccddd54369db4e83573c"
            "64995862ae849a240cf9d628ec182335",
            id="Subject ID",
            columns={
                "species": "Species",
                "age": "Age (years)",
                "weight": "Weight (kg)",
                "sex": "Sex",
            },
            extra={"housing": _HOUSING},
        ),
    ),
)

# Sampled: three T1w of the first subject, named
# `acq-mp2rage_acq-inv1_run-<n>_T1w` (two `acq` entities; their sidecars
# `acq_mp2rage_acq-inv1`): one `acq-mp2rageinv1` (the owner's rule: the
# sidecars do not have the fields of the BIDS `MP2RAGE` suffix). T2w and
# dwi: from the page.
MOUNTSINAI_S = Collection(
    site="mountsinai-s",
    title="Mount Sinai School of Medicine (Siemens)",
    page="mssm2.html",
    archives=("mountsinai-S.tar.gz",),
    wrapper="site-mountsinai-S",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "dwi"),
    summary=(
        "Anatomical (MP2RAGE inversions, T2w) and diffusion-weighted MRI "
        "of anaesthetised rhesus macaques, scanned at the Icahn School of "
        "Medicine at Mount Sinai on a Siemens scanner. The page says 6 "
        "monkeys; its table lists 5."
    ),
    sample=(
        "5 monkeys, 5.3-6.3 years, 7.7-11 kg, 5 male; from the INDI "
        "page: 6 monkeys"
    ),
    scanner="Siemens Skyra 3 T, 4-channel clamshell coil",
    investigators=(
        "Paula L. Croxson",
        "Lazar Fleysher",
        "Sean Froudist-Walsh",
        "Christienne G. Damatac",
        "Jamie Nagy",
    ),
    acknowledgements=_MSSM_ACK,
    funding=_MSSM_FUNDING,
    ethics=_MSSM_ETHICS,
    aliases=("mssm2",),
    renames=(
        (r"_acq[-_]([A-Za-z0-9]+)_acq-([A-Za-z0-9]+)(?=_)", r"_acq-\1\2"),
    ),
    phenotypes=(
        Phenotype(
            file="mountsinai-S.csv",
            sha256="91a07e2764aaeffa3a184d8dc6e6327f"
            "924807a11fb91209770aa824a25aa897",
            id="Subject ID",
            columns={
                "species": "Species",
                "age": "Age (years)",
                "weight": "Weight (kg)",
                "sex": "Sex",
            },
            extra={"housing": _HOUSING},
        ),
    ),
)

# Sampled: T1w (sessions 001 and 002), T2w and bold of the first
# subject; no quirk.
NEWCASTLE = Collection(
    site="newcastle",
    title="Newcastle University",
    page="newcastle.html",
    archives=("newcastle.tar.gz",),
    wrapper="site-newcastle",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold"),
    summary=(
        "Anatomical (T1w, T2w) and resting-state functional MRI of 14 "
        "research-bred rhesus macaques, most of them scanned awake, at the "
        "Institute of Neuroscience of Newcastle University (one or two "
        "sessions per subject)."
    ),
    sample="14 monkeys, 3.9-13.14 years, 7.2-18 kg, 12 male, 2 female",
    scanner="Bruker vertical 4.7 T primate scanner",
    investigators=(
        "Christopher I. Petkov",
        "Jennifer Nacef",
        "Alexander Thiele",
        "Colline Poirier",
        "Fabien Balezeau",
        "Timothy D. Griffiths",
        "Michael Schmid",
        "Michael Ortiz",
    ),
    acknowledgements=(
        "We thank Fabien Balezeau and David Hunter for assistance with "
        "scanning. We also thank Melissa Bateson, PI on NC3Rs Grant "
        "application supporting this data collection (NC/K000802/1). "
        "Petkov lab acknowledges Ben Wilson, Ross Muers & Heather Slater "
        "for data collection and contributions."
    ),
    funding=(
        "Wellcome Trust (WT091681MA received by TDG; WT092606AIA received "
        "by CIP and YK)",
        "National Centre for 3Rs: Project grant received by AT, CP and "
        "Melissa Bateson (NC/K000802/1). Pilot grant received by CIP and "
        "Heather Slater (NC/K000608/1)",
        "U.K. Biotechnology and Biological Sciences Research Council "
        "(BBSRC grant number BB/J009849/1 received by CIP and YK, joint "
        "with Quoc Vuong)",
        "National Institutes of Health intramural contract received by CIP "
        "and YK (M. Mishkin laboratory)",
    ),
    ethics=(
        "UK Home Office (Animal Scientific Procedures Act 1986, European "
        "Directive 2010/63/EU); local Animal Welfare Review Body (AWERB); "
        "Animal in Sciences Committee (UK), as part of the Home Office "
        "Project License approval",
    ),
    citations=(
        Citation(
            "Rinne T, Muers R, Salo E, Slater H, Petkov CI. Functional "
            "imaging of audio-visual selective attention in monkeys and "
            "humans: How do lapses in monkey performance affect "
            "cross-species correspondences? Cereb Cortex 27:3471-3484, "
            "2017."
        ),
        Citation(
            "Poirier C, Baumann S, Joly O, Hunter D, Balezeau F, Sun L, "
            "Rees A, Petkov CI, Thiele A, Griffiths TD. Auditory motion "
            "specific mechanisms in the monkey brain. PLoS Biol e2001379, "
            "2017."
        ),
        Citation(
            "Slater H, Milne AE, Wilson B, Muers RS, Balezeau F, Hunter D, "
            "Thiele A, Griffiths T, Petkov CI. Individually customizable "
            "non-invasive head immobilization system for non-human "
            "primates with an option for voluntary engagement. J Neurosci "
            "Methods 269:46-60, 2016."
        ),
        Citation(
            "Wilson B, Kikuchi Y, Sun L, Hunter D, Dick F, Smith K, Thiele "
            "A, Griffiths T, Marslen-Wilson WD, Petkov CI. Auditory "
            "sequence processing reveals evolutionarily conserved regions "
            "of frontal cortex in human and nonhuman primates. Nat Commun "
            "6:8901, 2015.",
            "10.1038/ncomms9901",
        ),
    ),
    phenotypes=(
        Phenotype(
            file="newcastle.csv",
            sha256="c22fb2ade3d0a0bdb0ffcdca68eaf80c"
            "f8617e1d05ecd8113a60b4cfcd1c5c5d",
            id="Subject ID",
            columns={
                "species": "Species",
                "age": "Age (years)",
                "weight": "Weight",
                "sex": "Sex",
            },
            values={"weight": _NA},
            extra={
                "awake": (
                    "Scanned Awake",
                    "Whether the animal was scanned "
                    "awake (Y/N), as in the table of "
                    "the INDI page",
                )
            },
        ),
    ),
)

# Sampled: three T1w (`run_<n>`), a field map (`run_1_phasediff` and
# `run_1_magnitude1`, its sidecar `{}`) and a bold of the first subject.
# T2w: from the page. The page table gives ranges ("5 - 6 years"): read
# with value aliases (a range is n/a), the text kept.
NIN = Collection(
    site="nin",
    title="Netherlands Institute for Neuroscience",
    page="nin.html",
    archives=("nin.tar.gz",),
    wrapper="site-nin",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold", "fmap"),
    summary=(
        "Anatomical (T1w, T2w), field map and resting-state functional MRI "
        "of 2 anaesthetised rhesus macaques, scanned at the Netherlands "
        "Institute for Neuroscience (Amsterdam)."
    ),
    sample=(
        "2 monkeys, 5 years, 2 male; from the INDI page: 5-6 years, "
        "7.5-10.5 kg"
    ),
    scanner="Philips Ingenia 3 T, custom 8-channel phased-array receive "
    "coil (KU Leuven)",
    investigators=("P. Christiaan Klink", "Pieter R. Roelfsema"),
    acknowledgements=(
        "We thank Kor Brandsma and Anneke Ditewig for help with animal "
        "training and surgical procedures, and Jonathan Williford for help "
        "with animal training, data collection, and analysis."
    ),
    funding=(
        "Netherlands Organisation for Scientific Research (NWO): Brain and "
        "Cognition grant 433-09-208 [PRR], ALW grant 823-02-010 [PRR], VENI "
        "grant 451-13-023 [PCK]",
        "European Union: Seventh Framework Program (project 269921 "
        '"BrainScaleS") [PRR], Marie Curie action "ABC" grant agreement '
        '7202070 "Human Brain Project" [PRR], ERC grant agreement 339490 '
        '"Cortic_al_gorithms"',
    ),
    ethics=(
        "Institutional Animal Care and Use Committee of the Royal "
        "Netherlands Academy of Arts and Sciences",
    ),
    phenotypes=(
        Phenotype(
            file="nin.csv",
            sha256="bb891ab8dbab8bf8513eeeaf0949bd67"
            "ff43153a7e3c23503b7cb5effd9a894c",
            id="Subject ID",
            columns={
                "age": "Age (years)",
                "weight": "Weight (kg)",
                "sex": "Sex",
            },
            values={
                "age": {"5 - 6 years": "", "5 years": "5"},
                "weight": {"8.5 - 10.5 kg": "", "7.5 - 8.5 kg": ""},
            },
            extra={
                "age_text": (
                    "Age (years)",
                    "Age as given by the table of the "
                    "INDI page (a range: no age)",
                ),
                "weight_text": (
                    "Weight (kg)",
                    "Body weight as given by the "
                    "table of the INDI page (a "
                    "range: no weight)",
                ),
            },
        ),
    ),
)

# Sampled: three T1w of the first subject, `run_<n>_ce-mion` (underscore
# and order: generic repairs), in its session 001, which the page's MION
# table says had MION. bold: from the page. The first subject is
# `sub-032144`, which is also the first subject of `princeton`.
NKI = Collection(
    site="nki",
    title="Nathan Kline Institute",
    page="nki.html",
    archives=("nki.tar.gz",),
    wrapper="site-nki",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "bold"),
    summary=(
        "Anatomical (T1w) and functional MRI (resting state and "
        "naturalistic viewing) of 2 rhesus macaques, anaesthetised or "
        "awake, over many sessions with or without the contrast agent MION "
        "(the page's table of sessions), scanned at the Nathan Kline "
        "Institute."
    ),
    sample="2 monkeys, 6-7 years, 2.5-6.4 kg, 1 male, 1 female",
    scanner="Siemens Tim Trio 3 T, 8-channel surface coil",
    investigators=(
        "Charles Schroeder",
        "Michael P. Milham",
        "Arnaud Falchier",
        "Stan Colcombe",
        "Gary Linn",
        "Deborah Ross",
        "Ting Xu",
        "R. Cameron Craddock",
    ),
    funding=(
        "BRAIN Initiative (R01MH111439)",
        'Sylvio O. Conte Center "Neurobiology and Dynamics of Active '
        'Sensing" (P50MH109429)',
    ),
    ethics=("NKI Institutional Animal Care and Use Committee (IACUC)",),
    citations=(
        Citation(
            "Xu T, Falchier A, Sullivan E, Linn G, Ramirez J, Ross D, et al. "
            "Delineating the macroscale areal organization of the macaque "
            "cortex in vivo. bioRxiv 155952, 2017 (preprint)."
        ),
    ),
    phenotypes=(
        Phenotype(
            file="nki.csv",
            sha256="33bbffdbd280a6a04c54a1511d10578d"
            "07aef3145ac65412e4a602d41472bbe8",
            id="Subject ID",
            columns={
                "age": "Age (years)",
                "weight": "Weight (kg)",
                "sex": "Sex",
            },
        ),
        Phenotype(
            file="nki_mion.csv",
            sha256="dbdd8899292cc2f3e3b54c11616a9150"
            "174547e056817fde2a5d425291246e64",
            id="Subject ID",
            level="sessions",
            session="Session",
            extra={
                "mion": (
                    "Mion",
                    "Whether the session used the contrast "
                    "agent MION (Yes/No), as in the table "
                    "of the INDI page",
                )
            },
        ),
    ),
)

# Sampled: two T1w of the first subject, `sub-032144`: the label of the
# first subject of `nki`, while the page table lists 32114 and 32115
# (other scan parameters than NKI's: a typo or a collision, unverified;
# the labels are kept as they are, and the subjects on disk that the
# table does not list get a row with their species). T2w, bold, field
# maps and dwi: from the page.
PRINCETON = Collection(
    site="princeton",
    title="Princeton NA&P Lab",
    page="princeton.html",
    archives=("princeton.tar.gz",),
    wrapper="site-princeton",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold", "fmap", "dwi"),
    summary=(
        "Anatomical and diffusion-weighted MRI (and, in the table of "
        "collections, T2w, resting state and field maps) of 2 "
        "anaesthetised rhesus macaques, scanned at the Princeton "
        "Neuroscience Institute."
    ),
    sample="2 monkeys, 4.7-5.5 kg, 2 male; from the INDI page: 3 years",
    scanner="Siemens Prisma VE11C 3 T, Siemens 11 cm loop coil",
    investigators=("Mark Pinsk", "Sabine Kastner"),
    acknowledgements=(
        "This data repository was supported by the following grants: NIMH "
        "1P50MH109429; NIMH R01MH064043; NEI R01EY017699."
    ),
    ethics=("Princeton University IACUC",),
    defaults={"sex": "M"},
    column_notes={
        "sex": (
            'Every subject: the INDI page of the collection says "Sex '
            'distribution: both male" '
            "(https://fcon_1000.projects.nitrc.org/indi/PRIME/princeton.html)"
        )
    },
    phenotypes=(
        Phenotype(
            file="princeton.csv",
            sha256="9a6f35eccf57a98add69aa6d9f978767"
            "5c1a2e61a0356103bc1cb790b7330df3",
            id="Subject ID",
            columns={"species": "Animal Species", "weight": "Weight (kg)"},
            extra={
                "date_of_birth": (
                    "Date of Birth",
                    "Date of birth (month/day/year), as in the "
                    "table of the INDI page (no scan date: no "
                    "age)",
                )
            },
        ),
    ),
)

# Sampled: T1w of the first four subjects; no quirk. bold and T2w: from
# the page. The page table writes species `Mmulatta`, sex `m`/`f` and
# `NA`.
SBRI = Collection(
    site="sbri",
    title="Stem Cell and Brain Research Institute",
    page="sbri.html",
    archives=("sbri.tar.gz",),
    wrapper="site-sbri",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold"),
    summary=(
        "Anatomical and resting-state functional MRI of 22 anaesthetised "
        "rhesus and cynomolgus macaques, scanned at the CERMEP imaging "
        "centre (Lyon) for the Stem Cell and Brain Research Institute."
    ),
    sample=(
        "22 monkeys (16 rhesus, 6 cynomolgus), 3.6-13.9 years, "
        "3.35-11.35 kg, 9 male, 13 female"
    ),
    scanner="Siemens Sonata 1.5 T and Siemens Prisma 3 T",
    investigators=("Emmanuel Procyk", "Charles R.E. Wilson", "Céline Amiez"),
    acknowledgements=(
        "Data have been acquired at the CERMEP Lyon centre for brain "
        "imaging, with the crucial help of Danielle Ibarrola and Franck "
        "Lamberton at the Primage platform. We also thank Pierre Misery "
        "and Camille Lamy for their help, the animal facility staff for "
        "their work and attention, and C. Nay, P. Giroud, and J. Beneyton "
        "for administrative support."
    ),
    funding=(
        "Agence National de la Recherche",
        "Fondation Neurodis",
        "LabEx CORTEX ANR-11-LABX-0042",
        "Fondation de France",
        "Human Frontier Science Program",
        "Fondation pour la Recherche Médicale",
    ),
    ethics=(
        "European Community Council Directive (1986) and European "
        "Directive (2010); Comité d'Ethique Lyonnais pour les Neurosciences "
        "Expérimentales CELYNE, C2EA #42 (C2EA42-11-11-0402-004, "
        "C2EA42-13-02--0402-10, C2EA42-12-11-0402-007, 2015012018228178 "
        "(AP AFIS# 189).02, 3245-201512161305864)",
    ),
    citations=(
        Citation(
            "Wilson CRE, Stoll FM, Vezoli J, Faraut MCM, Leviel V, "
            "Knoblauch K, Procyk E. Prefrontal markers and cognitive "
            "performance are dissociated during progressive dopamine "
            "lesion. PLoS Biol 14(11):e1002576, 2016.",
            "10.1371/journal.pbio.1002576",
        ),
        Citation(
            "Stoll FM, Fontanier V, Procyk E. Specific frontal neural "
            "dynamics contribute to decisions to check. Nat Commun "
            "7:11990, 2016.",
            "10.1038/ncomms11990",
        ),
    ),
    phenotypes=(
        Phenotype(
            file="sbri_pheno.csv",
            sha256="b3b8078a4b14b83fcb25d30cc14203ad"
            "97b81ee02d3f261acd7d35377efc0264",
            id="SubID",
            columns={
                "species": "species",
                "age": "age scan (y)",
                "weight": "Weight (kg)",
                "sex": "sexe",
            },
            values={
                "species": {
                    "Mmulatta": "Macaca mulatta",
                    "Mfascicularis": "Macaca fascicularis",
                },
                "weight": _NA,
            },
        ),
    ),
)

# Sampled: one T1w of the first subject (the first member is 79 MB).
# T2w, bold, field maps and dwi: from the page.
UCDAVIS = Collection(
    site="ucdavis",
    title="University of California, Davis",
    page="ucdavis.html",
    archives=("ucdavis.tar.gz",),
    wrapper="site-ucdavis",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold", "fmap", "dwi"),
    summary=(
        "Anatomical, resting-state functional, field map and "
        "diffusion-weighted MRI of 19 aged, anaesthetised female rhesus "
        "macaques, scanned at the California National Primate Research "
        "Center (Davis)."
    ),
    sample="19 monkeys, 18.6-22.5 years, 7.28-12.62 kg, 19 female",
    scanner="Siemens Skyra 3 T, 4-channel clamshell coil",
    investigators=("Mark G. Baxter", "Paula L. Croxson", "John H. Morrison"),
    acknowledgements=(
        "We thank Mary Roberts, Deborah Kent, Lisa Novik, Michael "
        "Buonocore (deceased) for their support."
    ),
    funding=("This data repository was supported by NIA P01-AG016765.",),
    ethics=("UC-Davis IACUC",),
    phenotypes=(
        Phenotype(
            file="ucdavis.csv",
            sha256="6fac381231882a38adb2adbcbcebb978"
            "ea64c9b7997e2353d5c8f1f8a2ba1faa",
            id="Subject ID",
            columns={
                "species": "Species",
                "age": "Age (years)",
                "weight": "Weight (kg)",
                "sex": "Sex",
            },
            extra={"housing": _HOUSING},
        ),
    ),
)

# Sampled: T1w and T2w of the first subject; no quirk. bold, field maps
# and dwi: from the page. The page table gives "over 10 y.o" (n/a, the
# text kept) and the species "Macaque" (the page: rhesus).
UMINN = Collection(
    site="uminn",
    title="University of Minnesota",
    page="uminn.html",
    archives=("uminn.tar.gz",),
    wrapper="site-uminn",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold", "fmap", "dwi"),
    summary=(
        "Anatomical, resting-state functional, field map and "
        "diffusion-weighted MRI of 2 anaesthetised rhesus macaques at 7 T, "
        "scanned at the Center for Magnetic Resonance Research of the "
        "University of Minnesota."
    ),
    sample="2 monkeys, 2 female; from the INDI page: over 10 years",
    scanner="Siemens 7 T, 4-channel clamshell coil",
    investigators=("Essa Yacoub", "Noam Harel"),
    acknowledgements="We thank Gregor Adriany and Lynn Utecht for their "
    "support.",
    funding=(
        "This data repository was supported by the following grants: "
        "R01-NS081118; R01-NS085188; P41-EB015894; P30-NS076408; the "
        "University of Minnesota Udall center P50NS098573.",
    ),
    phenotypes=(
        Phenotype(
            file="uminn.csv",
            sha256="5d0127e811e0e43c57d53b566ba6595a"
            "cc9fbd8844d08878c4a2244ca6ce61d8",
            id="Subject ID",
            columns={"species": "Species", "age": "Age (Years)", "sex": "Sex"},
            values={
                "species": {"Macaque": "Macaca mulatta"},
                "age": {"over 10 y.o": ""},
            },
            extra={
                "age_text": (
                    "Age (Years)",
                    "Age as given by the table of the INDI page",
                )
            },
        ),
    ),
)

# Sampled: T1w (`acq-mp2rage`, its sidecar `acq_mp2rage`, `{}`), T2w and
# bold of the first subject.
UWO = Collection(
    site="uwo",
    title="University of Western Ontario",
    page="uwo.html",
    archives=("uwo.tar.gz",),
    wrapper="site-uwo",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold"),
    summary=(
        "Anatomical (T1w from MP2RAGE, T2w) and resting-state functional "
        "MRI of 12 anaesthetised rhesus macaques at 7 T, scanned at the "
        "Centre for Functional and Metabolic Mapping of the Robarts "
        "Research Institute (University of Western Ontario)."
    ),
    sample="12 monkeys, 4-8 years, 6.1-11.8 kg, 12 male",
    scanner="Siemens Magnetom 7 T, custom 24-channel receive and 8-channel "
    "transmit coil",
    investigators=("Stefan Everling", "Ravi Menon"),
    acknowledgements=(
        "We would like to thank N. Hague and A. Kirley for expert "
        "veterinary care and T. Szekeres and J. Gati for MR expertise."
    ),
    funding=(
        "Canadian Institutes of Health Research",
        "Natural Science and Engineering Research Council",
        "Brain Canada",
    ),
    ethics=(
        "Animal Use Subcommittee of the University of Western Ontario "
        "Council on Animal Care (Canadian Council of Animal Care "
        "policy)",
    ),
    citations=(
        Citation(
            "Ghahremani M, Hutchison RM, Menon RS, Everling S. Frontoparietal "
            "functional connectivity in the common marmoset. Cereb Cortex "
            "27(8):3890-3905, 2017."
        ),
    ),
    phenotypes=(
        Phenotype(
            file="uwo.csv",
            sha256="a66a8b2c3fae484cb574ec31c358914b"
            "0aa5d7172c09f99020780fb220b5fba9",
            id="Subject ID",
            columns={
                "species": "Species",
                "age": "Age (years)",
                "weight": "Weight (kg)",
                "sex": "Sex",
            },
            extra={
                "implant": (
                    "Implant",
                    "Whether the animal has a head "
                    "implant (Y/N; with one, it was head "
                    "fixed with a head post), as in the "
                    "table of the INDI page",
                )
            },
        ),
    ),
)

# Sampled: one dwi of the first subject (the first member is 1 GB): the
# only modality of the page. Its page says the download is encrypted;
# the archive on the bucket is a plain gzip (read).
OXFORD_PM = Collection(
    site="oxford-pm",
    title="University of Oxford (post-mortem)",
    page="oxford2.html",
    archives=("oxford-PM.tar.gz",),
    wrapper="site-oxford-PM",
    species="Macaca mulatta",
    licence=_NC,
    keys=("dwi",),
    summary=(
        "Post-mortem diffusion-weighted MRI of the brains of 6 rhesus "
        "macaques, scanned at 7 T at the Wellcome Centre for Integrative "
        "Neuroimaging (WIN), University of Oxford."
    ),
    sample=(
        "6 monkeys, 4 male, 2 female; from the INDI page: brains "
        "scanned post-mortem, 4.03-15.81 years at death"
    ),
    scanner="Agilent 7 T, 72 mm quadrature birdcage coil",
    investigators=("Rogier B. Mars", "Jerome Sallet"),
    acknowledgements="Alexandre A. Khrapitchev, Davide Folloni",
    funding=(
        "BBSRC David Phillips Fellowship [BB/N019841/1]",
        "Wellcome/Royal Society Henry Dale Fellowship [105651/Z/14/Z]",
        "Wellcome Trust WIN core funding [203139/Z/16/Z]",
    ),
    aliases=("oxford2",),
    phenotypes=(
        Phenotype(
            file="Oxford_PM.csv",
            sha256="a0fa0e46aab616716707a7577e7bd860"
            "d4ac6d7ca59e2ae258e2d3219c05ac13",
            id="subid",
            columns={"sex": "Gender"},
            extra={
                "age_at_death": (
                    "Age at Death",
                    "Age at death (years; the brain was scanned post-mortem)",
                )
            },
        ),
    ),
)

# ----------------------------------------------------------------------
#   Batch B: public single-archive collections without a page table
# ----------------------------------------------------------------------
#
# Their INDI pages have no table: the bundled participants table
# (`make_prime_phenotypes.py <site> --listing`) lists the subjects of the
# sampled members (the first 32 MB of the archive) with the species of
# the page, and the sex or age that the page gives for every subject
# (`defaults`, cited in `participants.json`); the roast adds a row (with
# the species, and the defaults) for each other subject of the archive.
# `iscmj` and `rockefeller` hold two species (`species` is a tuple), and
# no source says which subject is which: their subjects have `species`
# `n/a` (one note per roast).


def _page_says(page: str, text: str) -> str:
    """A note of `participants.json`: the value of every subject, from
    the prose of an INDI page"""
    return (
        f'Every subject: the INDI page of the collection says "{text}" '
        f"(https://fcon_1000.projects.nitrc.org/indi/PRIME/{page})"
    )


# Sampled: one `task-movie` bold of the first subject, without a sidecar
# (the first member is 218 MB).
CALTECH = Collection(
    site="caltech",
    title="California Institute of Technology",
    page="caltech.html",
    archives=("caltech.tar.gz",),
    wrapper="site-caltech",
    species="Macaca mulatta",
    licence=_NC,
    keys=("bold",),
    summary=(
        "Naturalistic-viewing functional MRI of 2 awake rhesus macaques "
        "who watched a complete movie (Baraka, 1992, without sound) in 10 "
        "runs, with the contrast agent MION (Feraheme), scanned at the "
        "California Institute of Technology."
    ),
    sample="2 monkeys, 4-6 years, 5-7 kg, both male",
    scanner="Siemens Tim Trio 3 T with the head-only gradient insert "
    "AC88, 8-channel phased-array coil",
    investigators=("Reza Rajimehr", "Doris Tsao"),
    acknowledgements=(
        "We would like to thank Nicole Schweers, Simon Kornblith, and "
        "Robert Desimone."
    ),
    funding=("NIH grant R01 EY019702 to D.T.",),
    ethics=(
        "Caltech Institutional Animal Care and Use Committee (protocol "
        "#1574), in conformity with US National Institutes of Health "
        "guidelines",
    ),
    citations=(
        Citation(
            "Functional parcellation of visual cortex in humans and monkeys "
            "(the publication of the INDI page, which gives its title only)."
        ),
    ),
    defaults={"sex": "M"},
    column_notes={
        "sex": _page_says("caltech.html", "Sex distribution: both male")
    },
)

# Sampled: three T1w of the first subject (dcm2niix sidecars; Siemens
# Sonata 1.5 T at CERMEP); no quirk. T2w and bold: from the page.
LYON = Collection(
    site="lyon",
    title="Lyon Neuroscience Research Center",
    page="crnl.html",
    archives=("lyon.tar.gz",),
    wrapper="site-lyon",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold"),
    summary=(
        "Anatomical (T1w, T2w) and resting-state functional MRI of 4 "
        "rhesus macaques, awake, with the contrast agent MION, from the "
        "Lyon Neuroscience Research Center (CRNL)."
    ),
    sample="4 monkeys, 5-12 (no unit on the page), 5-7 kg, all female",
    scanner="Siemens Sonata 1.5 T and Siemens Prisma 3 T",
    investigators=("Fadila Hadj-Bouziane", "Martine Meunier", "Carole Guedj"),
    funding=(
        "French National Research Agency (ANR) grant ANR-14-CE13-0005-1",
    ),
    ethics=(
        "Authorized by the French Ministry for Higher Education and "
        "Research (project no. 20-12-0401-005), after ethical evaluation "
        "by the French Committee on the Ethics of Experiments in Animals "
        "(C2EA) CELYNE, C2EA number 42",
    ),
    aliases=("crnl",),
    defaults={"sex": "F"},
    column_notes={
        "sex": _page_says("crnl.html", "Sex distribution: All female")
    },
)

# Sampled: one `task-resting` bold of the first subject, its sidecar
# with the typos `MagneticFieldStrenth` and `ManufacturesModelName` (a
# generic repair). T1w and dwi: from the page.
NEUROSPIN = Collection(
    site="neurospin",
    title="NeuroSpin",
    page="neurospin.html",
    archives=("neurospin.tar.gz",),
    wrapper="site-neurospin",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "bold", "dwi"),
    summary=(
        "Anatomical (T1w), resting-state functional and diffusion-weighted "
        "MRI of 10 anaesthetised rhesus macaques, with and without the "
        "contrast agent MION, scanned at NeuroSpin (CEA Saclay). The table "
        "of collections of the PRIME-DE page gives 3 subjects."
    ),
    sample="10 monkeys, 4-15 (no unit on the page), 5-11 (no unit), "
    "8 male, 2 female",
    scanner="Siemens Tim Trio 3 T and Siemens Prisma Fit; 1-channel TxRx "
    "and 1Tx-8Rx coils",
    investigators=("Bechir Jarraya", "Stanislas Dehaene"),
    acknowledgements="CEA, University Paris-Saclay, Inserm, Fondation de "
    "France, ERC",
    funding=("Inserm, CEA, ERC",),
    ethics=(
        "CETEA #10-003, #12-086, #16-040 and #16-043 (institution IRB "
        "and Government)",
    ),
)

# Sampled: one T1w of the first subject, without a sidecar (the first
# member is 55 MB). T2w, bold and field maps: from the page.
OHSU = Collection(
    site="ohsu",
    title="Oregon National Primate Research Center, Oregon Health and "
    "Science University",
    page="ohsu.html",
    archives=("ohsu.tar.gz",),
    wrapper="site-ohsu",
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "T2w", "bold", "fmap"),
    summary=(
        "Anatomical (T1w, T2w), resting-state functional MRI and field "
        "maps of 2 anaesthetised rhesus macaques, with the contrast agent "
        "ferumoxytol, scanned at the Advanced Imaging Research Center of "
        "Oregon Health and Science University."
    ),
    sample="2 monkeys, 5 years, 7.3-8.5 kg, both male",
    scanner="Siemens Tim Trio 3 T, 15-channel knee coil",
    investigators=(
        "Elinor L. Sullivan",
        "Julian Ramirez",
        "Eric Feczko",
        "Jennifer Bagley",
        "Eric Earl",
        "Oscar Miranda-Domingue",
        "Damien Fair",
    ),
    acknowledgements=(
        "We appreciate assistance provided by Advanced Imaging Research "
        "Center technicians Michael Reusz and Vincent Warren."
    ),
    funding=(
        # (the page writes "R01 MH107508R01": the grant is R01 MH107508)
        "Grant R01 MH107508 (ES) from the National Institute of Mental Health",
        "Grant P51 OD011092 for the operation of ONPRC",
    ),
    ethics=(
        "Oregon National Primate Research Center (ONPRC) Institutional "
        "Animal Care and Use Committee, in accordance with National "
        "Institutes of Health guidelines",
    ),
    defaults={"sex": "M", "age": "5"},
    column_notes={
        "sex": _page_says("ohsu.html", "Sex distribution: Both male"),
        "age": _page_says("ohsu.html", "Age distribution: 5 years"),
    },
)

# Sampled: a `rec-mean` T1w (its sidecar: Siemens Prisma, 3 T) and a
# `rec-realigned_task-rest` bold (entity order, a generic repair) of the
# first subject. The INDI page of the collection is an unfilled template
# (sample size 5, no licence block, no ages, weights or sexes; its intro
# says 8 monkeys, its species rhesus only): species, number of subjects,
# scanners and licence are those of the table of collections of the
# PRIME-DE page.
ISCMJ = Collection(
    site="iscmj",
    title="Institut des Sciences Cognitives Marc Jeannerod",
    page="iscmj.html",
    archives=("iscmj.tar.gz",),
    wrapper="site-iscmj",
    species=("Macaca mulatta", "Macaca fascicularis"),
    licence=_NC,
    keys=("T1w", "bold"),
    summary=(
        "Anatomical (T1w), resting-state and task functional MRI of 8 "
        "rhesus and cynomolgus macaques, anaesthetised or awake, with the "
        "contrast agent MION, from the Institut des Sciences Cognitives "
        "Marc Jeannerod (Lyon), scanned at the CERMEP imaging centre. "
        "Species, size and licence are those of the table of collections "
        "of the PRIME-DE page (the page of the collection says rhesus "
        "only, and a sample of 5)."
    ),
    sample="8 monkeys (rhesus and cynomolgus)",
    scanner="Siemens Sonata 1.5 T and Siemens Prisma 3 T",
    investigators=("Suliann Ben Hamed", "Bassem Hiba"),
    acknowledgements=(
        "Franck Lamberton, head of CERMEP 3T MRI facility; Danièle "
        "Ibarrola, head of CERMEP 1.5T MRI facility."
    ),
    ethics=(
        "Projects authorized by the French Ministry for Higher Education "
        "and Research (projects no. C2EA42-12100401002, "
        "C2EA42-2015090114042892 and APAFIS#8126-2016120910476056) in "
        "accordance with the French transposition texts of Directive "
        "2010/63/EU, based on ethical evaluation by the French Committee "
        "on the Ethics of Experiments in Animals (C2EA) CELYNE registered "
        "at the national level as C2EA number 42",
    ),
    citations=(
        Citation(
            "Cléry J, Guipponi O, Odouard S, Wardak C, Ben Hamed S. "
            "Cortical networks for encoding near and far space in the "
            "non-human primate. bioRxiv, 2018 (preprint).",
            "10.1101/261677",
        ),
        Citation(
            "Cléry J, Amiez C, Guipponi O, Wardak C, Procyk E, Ben Hamed S. "
            "Reward activations and face fields in monkey cingulate motor "
            "areas. J Neurophysiol, 2017.",
            "10.1152/jn.00749.2017",
        ),
        Citation(
            "Cléry J, Guipponi O, Odouard S, Pinède S, Wardak C, Ben Hamed "
            "S. The prediction of impact of a looming stimulus onto the "
            "body is subserved by multisensory integration mechanisms. J "
            "Neurosci 37(44):10656-10670, 2017."
        ),
        Citation(
            "Wardak C, Guipponi O, Pinède S, Ben Hamed S. Tactile "
            "representation of the head and shoulders assessed by fMRI in "
            "the nonhuman primate. J Neurophysiol 115(1):80-91, 2016."
        ),
        Citation(
            "Guipponi O, Cléry J, Odouard S, Wardak C, Ben Hamed S. Whole "
            "brain mapping of visual and tactile convergence in the "
            "macaque monkey. Neuroimage 117:93-102, 2015."
        ),
        Citation(
            "Cléry J, Guipponi O, Wardak C, Ben Hamed S. Neuronal bases of "
            "peripersonal and extrapersonal spaces, their plasticity and "
            "their dynamics: Knowns and unknowns. Neuropsychologia "
            "70:313-26, 2015."
        ),
        Citation(
            "Guipponi O, Odouard S, Pinède S, Wardak C, Ben Hamed S. fMRI "
            "cortical correlates of spontaneous eye blinks in the nonhuman "
            "primate. Cereb Cortex 25(9):2333-45, 2015."
        ),
        Citation(
            "Guipponi O, Wardak C, Ibarrola D, Comte J-C, Sappey-Marinier "
            "D, Pinède S, Ben Hamed S. Multimodal Convergence within the "
            "Intraparietal Sulcus of the Macaque Monkey. J Neurosci "
            "33:4128-4139, 2013."
        ),
    ),
)

# Sampled: a T1w (sidecar keys `TE`, `TI`, `Slice`, `Resolution`: generic
# repairs) and a `task-resting` bold of the first subject. Field maps:
# from the page.
ROCKEFELLER = Collection(
    site="rockefeller",
    title="Rockefeller University",
    page="rockefeller.html",
    archives=("rockefeller.tar.gz",),
    wrapper="site-rockefeller",
    species=("Macaca mulatta", "Macaca fascicularis"),
    licence=_NC,
    keys=("T1w", "bold", "fmap"),
    summary=(
        "Anatomical (T1w), field map and resting-state functional MRI of "
        "6 anaesthetised rhesus and cynomolgus macaques, with the contrast "
        "agent ferumoxytol, from the Rockefeller University (New York)."
    ),
    sample="6 monkeys (5 rhesus, 1 cynomolgus), 3-5 years, 5.4-7.3 kg, "
    "all male",
    scanner="Siemens Tim Trio 3 T with the AC88 gradient insert; "
    "8-channel phased-array receive coil with a single loop "
    "transmit",
    investigators=(
        "Caspar M. Schwiedrzik",
        "Winrich Freiwald",
        "Wilbert Zarco",
    ),
    acknowledgements=(
        "We would like to thank M. Borisov for the development of the "
        "stimulus control software (Visiko). S. Rasmussen and A. Gonzalez "
        "for expert veterinary and technical care."
    ),
    funding=(
        "A Human Frontier Science Program Long-Term Fellowship "
        "(LT001118/2012-L, CMS)",
        "The National Institutes of Health (F05 MH094113, WZ)",
        "An Irma T. Hirschl/Monique Weill-Caulier Trusts Award (WAF)",
        "A Pew Scholar Award in the Biomedical Sciences (WAF)",
        "A McKnight Scholars Award (WAF)",
        "A Human Frontier Science Program Research Grant (RGP0015/2013, WAF)",
        "The New York Stem Cell Foundation (NYSCF-R-NI23, WAF)",
        "The National Eye Institute (R01 EY021594, WAF)",
        "The National Institute of Mental Health (R01 MH105397, WAF)",
        "The NSF Science and Technology Center for Brains, Minds, and "
        "Machines (CCF-1231216/5710003506, WAF)",
        "The National Science Foundation (INSPIRE Track 2 DBI-1343174, WAF)",
        "WZ is a Pew Latin American Fellow (2010-000225-010). WAF is a New "
        "York Stem Cell Foundation-Robertson Investigator. CMS is "
        "currently supported by the European Union's Horizon 2020 "
        "research and innovation programme under the Marie "
        "Skłodowska-Curie grant agreement No. 706519",
    ),
    ethics=(
        "Institutional Animal Care and Use Committees of The Rockefeller "
        "University (protocol number 12585-H) and Weill-Cornell Medical "
        "College (protocol number 2010-0029), following the National "
        "Institutes of Health Guide for Care and Use of Laboratory "
        "Animals",
    ),
    citations=(
        Citation(
            "Schwiedrzik CM, Zarco W, Everling S, Freiwald WA. Face patch "
            "resting state networks link face processing to social "
            "cognition. PLoS Biol 13(9):e1002245, 2015."
        ),
    ),
    defaults={"sex": "M"},
    column_notes={
        "sex": _page_says("rockefeller.html", "Sex distribution: All male")
    },
)


# ----------------------------------------------------------------------
#   Batch C: BIDS at the root of the archives (no `site-<name>/` folder)
# ----------------------------------------------------------------------

# Listed in full (`tests/data/prime/rochester.txt`, 3 subjects): no
# description or README in the archive; bold named without a task
# (`dir-FH_bold`): `task-rest` (the page: resting-state); field maps
# `acq-fMRI_dir-<FH|HF>_epi`; every sidecar is `{}`. The page table
# writes the species "Macaque fascicularis".
ROCHESTER = Collection(
    site="rochester",
    title="University of Rochester Medical Center",
    page="rochester.html",
    archives=("rochester.tar.gz",),
    species="Macaca fascicularis",
    licence=_NC,
    keys=("T1w", "bold", "fmap"),
    width=7,
    default_task="rest",
    summary=(
        "Anatomical (T1w) and resting-state functional MRI, with field "
        "maps of reversed phase encoding, of 3 anaesthetised cynomolgus "
        "macaques, scanned at the University of Rochester Medical Center "
        "(Del Monte Institute for Neuroscience)."
    ),
    sample="3 monkeys, 3 years, 3.1-4.2 kg, 2 male, 1 female",
    scanner="Siemens Prisma 3 T, custom-built head coil",
    investigators=("Julie L. Fudge", "Edmund Kwok", "Keshov K. Sharma"),
    acknowledgements=(
        "Jianhui Zhong, PhD; Arun Venkataraman, MD-PhD; Axel Wismueller, "
        "MD-PhD"
    ),
    funding=(
        "URMC Center for Advanced Brain Imaging and Neurophysiology "
        '(06/01/2018 - 06/01/2021, "Large-scale Granger causality '
        "modeling of resting-state data in the macaque: validating an "
        'approach")',
    ),
    ethics=(
        "All experimental procedures for nonhuman primate research were "
        "approved by the University Committee on Animal Resources (UCAR) "
        "at University of Rochester and conformed to National Institutes "
        "of Health guidelines for the humane care and use of laboratory "
        "animals",
    ),
    phenotypes=(
        Phenotype(
            file="rochester_participants.csv",
            sha256="924d7e06bb3ff1c701cff96f5cb3af8e"
            "3ee83f81820baa63d216287c808af22a",
            id="id",
            columns={
                "species": "species",
                "sex": "sex",
                "age": "age_years",
                "weight": "weight_kg",
            },
            values={
                "species": {"Macaque fascicularis": "Macaca fascicularis"}
            },
            extra={
                "isoflurane": (
                    "iso_percent",
                    "Isoflurane concentration of the anaesthesia "
                    "(percent), as in the table of the INDI page",
                )
            },
        ),
    ),
)

#: The parts of the UW-Madison collection (`UWMadison/` on the bucket)
_UWMADISON_PARTS = tuple(
    f"UWMadison/site-uwmadison_part{n}.tar.gz" for n in range(1, 31)
)

# Sampled: the first 4 MB of parts 1, 2 and 30 (the first member of each
# subject is a T1w of about 90 MB): part 1 starts with the archive's
# description and participants table (all its cells quoted: repaired),
# then the subjects; each part holds a range of subjects, without
# sessions. Its participants table wins over the page table (the same
# rows, `uwmadison.csv`), which is the fallback while part 1 is not
# harvested. Not the UNC-Wisconsin dataset (`bx unc-wisconsin`).
UWMADISON = Collection(
    site="uwmadison",
    title="University of Wisconsin\u2013Madison",
    page="uwmadison.html",
    archives=_UWMADISON_PARTS,
    species="Macaca mulatta",
    licence=_NC,
    keys=("T1w", "bold", "dwi", "fmap"),
    width=4,
    participants="archive",
    harvest_subjects=True,
    summary=(
        "The UW-Madison Rhesus MRI dataset: anatomical (T1w), "
        "resting-state functional and diffusion-weighted MRI, with field "
        "maps, of 592 anaesthetised young rhesus macaques, scanned at two "
        "sites of the University of Wisconsin\u2013Madison: subjects "
        "whose label starts with 1 at site 1 (GE Discovery MR750), with 2 "
        "at site 2 (GE Signa EXCITE). The largest PRIME-DE collection, in "
        "30 archives (parts), each of a range of subjects. Not the "
        "UNC-Wisconsin dataset (`bx unc-wisconsin`)."
    ),
    sample="592 monkeys, 0.835616438-4.419178082 years, 327 male, 265 female",
    scanner="GE Discovery MR750 3 T (site 1), GE Signa EXCITE 3 T (site 2)",
    investigators=(
        "Ned Kalin",
        "Drew Fox",
        "Jonathan Oler",
        "Rasmus Birn",
        "Do Tromp",
        "Andy Alexander",
    ),
    acknowledgements=(
        "We thank Steve Shelton, Helen Van Valkenberg, Marissa Riedel, and "
        "the personnel of the Harlow Center for Biological Psychology, the "
        "Wisconsin National Primate Research Center, the HealthEmotions "
        "Research Institute, and the Waisman Laboratory for Brain Imaging "
        "and Behavior."
    ),
    funding=("R01-MH046729", "R01-MH081884", "P50-MH100031"),
    ethics=(
        "Procedures were performed using protocols that were approved by "
        "the University of Wisconsin Institutional Animal Care and Use "
        "Committee in compliance with the Guide for the Care and Use of "
        "Laboratory Animals published by the US National Institutes of "
        "Health",
    ),
    citations=(
        Citation(
            "Tromp DPM, Fox AS, Oler JA, Alexander AL, Kalin NH. The "
            "Relationship Between the Uncinate Fasciculus and Anxious "
            "Temperament Is Evolutionarily Conserved and Sexually "
            "Dimorphic. Biol Psychiatry 86(12):890-898, 2019."
        ),
        Citation(
            "Fox AS, Oler JA, Birn RM, Shackman AJ, Alexander AL, Kalin NH. "
            "Functional Connectivity within the Primate Extended Amygdala "
            "Is Heritable and Associated with Early-Life Anxious "
            "Temperament. J Neurosci 38(35):7611-7621, 2018."
        ),
        Citation(
            "Fox AS, Oler JA, Shackman AJ, Shelton SE, Raveendran M, McKay "
            "DR, Converse AK, Alexander A, Davidson RJ, Blangero J, Rogers "
            "J, Kalin NH. Intergenerational neural mediators of early-life "
            "anxious temperament. Proc Natl Acad Sci U S A "
            "112(29):9118-22, 2015."
        ),
        Citation(
            "Birn RM, Shackman AJ, Oler JA, Williams LE, McFarlin DR, "
            "Rogers GM, Shelton SE, Alexander AL, Pine DS, Slattery MJ, "
            "Davidson RJ, Fox AS, Kalin NH. Evolutionarily conserved "
            "prefrontal-amygdalar dysfunction in early-life anxiety. Mol "
            "Psychiatry 19(8):915-22, 2014."
        ),
        Citation(
            "Shackman AJ, Fox AS, Oler JA, Shelton SE, Davidson RJ, Kalin "
            "NH. Neural mechanisms underlying heterogeneity in the "
            "presentation of anxious temperament. Proc Natl Acad Sci U S A "
            "110(15):6145-50, 2013."
        ),
        Citation(
            "Rogers J, Raveendran M, Fawcett GL, Fox AS, Shelton SE, Oler "
            "JA, Cheverud J, Muzny DM, Gibbs RA, Davidson RJ, Kalin NH. "
            "CRHR1 genotypes, neural circuits and the diathesis for anxiety "
            "and depression. Mol Psychiatry 18(6):700-7, 2013."
        ),
        Citation(
            "Fox AS, Oler JA, Shelton SE, Nanda SA, Davidson RJ, Roseboom "
            "PH, Kalin NH. Central amygdala nucleus (Ce) gene expression "
            "linked to increased trait-like Ce metabolism and anxious "
            "temperament in young primates. Proc Natl Acad Sci U S A "
            "109(44):18108-13, 2012."
        ),
        Citation(
            "Oler JA, Birn RM, Patriat R, Fox AS, Shelton SE, Burghy CA, "
            "Stodola DE, Essex MJ, Davidson RJ, Kalin NH. Evidence for "
            "coordinated functional activity within the extended amygdala "
            "of non-human and human primates. Neuroimage 61(4):1059-66, "
            "2012."
        ),
        Citation(
            "Oler JA, Fox AS, Shelton SE, Rogers J, Dyer TD, Davidson RJ, "
            "Shelledy W, Oakes TR, Blangero J, Kalin NH. Amygdalar and "
            "hippocampal substrates of anxious temperament differ in their "
            "heritability. Nature 466(7308):864-8, 2010."
        ),
        Citation(
            "Roseboom PH, Nanda SA, Fox AS, Oler JA, Shackman AJ, Shelton "
            "SE, Davidson RJ, Kalin NH. Neuropeptide Y Receptor Gene "
            "Expression in the Primate Amygdala Predicts Anxious "
            "Temperament and Brain Metabolism. Biol Psychiatry 76:850-857, "
            "2015."
        ),
    ),
    phenotypes=(
        Phenotype(
            file="uwmadison.csv",
            sha256="c4e182f1dc3a01789c277665ea97bbb5"
            "3e27a44cd318d80d2183956bf69c0d58",
            id="participant_id",
            columns={"age": "age", "sex": "sex"},
        ),
    ),
)

# ----------------------------------------------------------------------
#   Batch D: MADI@700 (BIDS under a wrapper, macOS junk, derivatives)
# ----------------------------------------------------------------------

#: The MADI@700 data descriptor
_MADI700_PAPER = Citation(
    "Valcourt Caron A, Corbin N, Boissenin A, Gupta A, Nguyen T-H, "
    "Anandra S, Miraux S, Descoteaux M, Petit L, Wagner FB. In vivo "
    "submillimeter diffusion MRI dataset of 9 macaque brains curated for "
    "tractography. Sci Data 12:1199, 2025.",
    "10.1038/s41597-025-05350-9",
)
#: NMT v2 (the macaque template of AFNI) and its paper; unverified URL
_NMT_V2 = "https://doi.org/10.1016/j.neuroimage.2021.117997"
#: The members of a derivative that no BIDS rule describes, or whose
#: REQUIRED `SkullStripped` (anatomical and diffusion images) no source
#: gives
_VERSAFLOW_IGNORED = (
    "sub-*/atlases",
    "sub-*/dti",
    "sub-*/fodf",
    "sub-*/segmentation",
    "sub-*/tracking",
    "sub-*/transformations",
    "sub-*/anat/*_T1w.*",
    "sub-*/anat/*_T2w.*",
    "sub-*/dwi/*_dwi.*",
    "sub-*/dwi/*_b0.*",
)
_TEMPLATE_IGNORED = (
    "tpl-MADI700/atlases",
    "tpl-MADI700/dti",
    "tpl-MADI700/dwi",
    "tpl-MADI700/fodf",
    "tpl-MADI700/segmentation",
    "tpl-MADI700/anat/*_T1w.*",
    "tpl-MADI700/anat/*_T2w.*",
)

# Sampled: the first 32 MB of `bordeaux24.tar.gz` (2026-04, the owner's
# source; not the `BORDEAUX24/` folder of the bucket, its 2024
# pre-release): BIDS under the wrapper `MADI@700/`, an AppleDouble
# `._<name>` for every member and `.DS_Store` files (junk, dropped), the
# top-level files (README, CHANGES, the description, `participants.tsv`
# with `species` and `participants.json`), then the T1w and T2w of the
# first subject. dwi (`dir-AP`) and field maps (`dir-PA_epi`): from the
# pre-release folder and the page. Derivatives: the names of the
# pre-release folder (`tests/data/prime/madi700-derivatives.txt`; the
# archive's past its first 32 MB are unverified): `brain_extraction/`
# (masks named `sub-<l>_T1w_space-orig_desc-brain_mask`: the `T1w`
# dropped), `versaflow/` (per subject; folders that are not BIDS
# datatypes ignored) and `madi@700-template/` (`madi@700_<...>`: a
# template, `tpl-MADI700/` where the name is unambiguous). Licence: the
# archive's own description says "CC BY-SA 4.0", the INDI page CC BY 4.0
# (unverified which holds; the archive's is used, the stricter).
MADI700 = Collection(
    site="madi700",
    title="MADI@700 (University of Bordeaux)",
    page="MADI@700.html",
    archives=("bordeaux24.tar.gz",),
    wrapper="MADI@700",
    species="Macaca fascicularis",
    licence="CC-BY-SA-4.0",
    licence_name="CC BY-SA 4.0",
    licence_url="https://creativecommons.org/licenses/by-sa/4.0/",
    licence_terms=(
        "Creative Commons Attribution-ShareAlike 4.0, as the "
        "dataset_description.json of the archive says (its INDI page says "
        "CC BY 4.0, Creative Commons Attribution: the stricter of the two "
        "is given here)"
    ),
    keys=("T1w", "T2w", "dwi", "fmap"),
    participants="archive",
    # (labels `m01`...`m09`: not numbers)
    width=None,
    summary=(
        "The MADI@700 dataset: anatomical (T1w, T2w) and submillimeter "
        "(0.7 mm) diffusion-weighted MRI, with reversed phase-encoding "
        "field maps, of 9 cynomolgus macaques, scanned at the University "
        "of Bordeaux, with its derivatives (brain masks, the outputs of "
        "the Versaflow diffusion pipeline, and the MADI@700 template). "
        "No sessions."
    ),
    sample="9 monkeys, 3-23 years, 2.5-11.5 kg, 5 male, 4 female",
    scanner="Siemens Prisma 3 T, 64-channel head coil",
    investigators=(
        "Alex Valcourt Caron",
        "Nadège Corbin",
        "Adrien Boissenin",
        "Ankur Gupta",
        "Tho-Hai Nguyen",
        "Serge Anandra",
        "Sylvain Miraux",
        "Maxime Descoteaux",
        "Laurent Petit",
        "Fabien B Wagner",
    ),
    acknowledgements=(
        "This research was enabled in part by support provided by Calcul "
        "Québec (calculquebec.ca) and the Digital Research Alliance "
        "of Canada (alliancecan.ca)."
    ),
    funding=(
        "Bordeaux Neurocampus junior chair programme co-funded by the "
        "Région Nouvelle-Aquitaine and the University of Bordeaux "
        "Initiative of Excellence (IdEx) (F.B.W., Neurocampus junior "
        "chair)",
        "European Union's Horizon Europe research and innovation "
        "programme, European Research Council (ERC) Starting Grant "
        "agreement 101040391 (F.B.W., MEMOPROSTHETICS)",
    ),
    ethics=(
        "Institutional Animal Care and Use Committee of Bordeaux (CEEA-50, "
        "France)",
        "French Ministry of Higher Education and Research (APAFIS#26048-"
        "2020061216228969-v5 and APAFIS#25587-2020052908471774-v4), in "
        "accordance with the European Union directive 2010/63/EU",
    ),
    citations=(_MADI700_PAPER,),
    aliases=("MADI@700",),
    # (the page table is fetched for provenance: the archive's table, the
    # same rows, wins, and the curated copy, its labels in the archive's
    # case, `sub-m01`, is the fallback; the page writes `M01`)
    phenotypes=(
        Phenotype(
            file="MADI@700.csv",
            sha256="09673c2191d6b7bcb5b8aa231333441a"
            "f6573d1109b5955cc4c3737bb0932ba1",
            id="Animal ID",
            columns={
                "sex": "Sex",
                "age": "Age at anatomical MRI (years)",
                "weight": "Weight (kg)",
            },
            extra={
                "age_dwi": (
                    "Age at diffusion MRI (years)",
                    "Age at the diffusion MRI session (years), as in the "
                    "table of "
                    "the INDI page; `age` is the age at the anatomical "
                    "session",
                )
            },
            curated=True,
        ),
    ),
    derivatives=(
        Derivative(
            folder="brain_extraction",
            title="brain extraction",
            link="brainextraction",
            summary=(
                "Brain masks of the T1w image of each subject (deepbet, "
                "then fixed by hand), in the space of that image "
                "(`space-orig`)."
            ),
            generated_by=(
                {
                    "Name": "deepbet",
                    "Version": "1.0",
                    "CodeURL": "https://github.com/HumanBrainED/"
                    "NHP-BrainExtraction",
                },
                {
                    "Name": "Manual",
                    "Description": "Manual fixing of the brain masks",
                },
            ),
            renames=((r"_T1w(_space-orig_desc-brain_mask\.)", r"\1"),),
        ),
        Derivative(
            folder="versaflow",
            title="Versaflow",
            summary=(
                "The outputs of the Versaflow diffusion MRI pipeline for "
                "each subject: preprocessed images, brain masks, DTI and "
                "fODF maps, atlases and segmentations in the space of the "
                "subject, tractograms (`.trk`) and transforms to the NMT "
                "and MADI@700 templates."
            ),
            generated_by=(
                {
                    "Name": "Versaflow",
                    "Version": "1.0",
                    "CodeURL": "https://github.com/AlexVCaron/versaflow",
                },
            ),
            bidsignore=_VERSAFLOW_IGNORED,
        ),
        Derivative(
            folder="madi@700-template",
            name="madi700-template",
            title="MADI@700 template",
            summary=(
                "The MADI@700 template, built from the 9 subjects: T1w, "
                "T2w, brain and tissue masks, D99 and INIA19 atlases (in "
                "`tpl-MADI700/anat/`), and DTI, fODF and diffusion maps "
                "and the variance maps of each (in `tpl-MADI700/<folder "
                "of the archive>/`, named `madi700_<map>`)."
            ),
            generated_by=(
                {
                    "Name": "antsMultivariateTemplateConstruction2.sh",
                    "Version": "2.5.2",
                    "CodeURL": "https://github.com/ANTsX/ANTs",
                },
            ),
            renames=(
                (r"^anat/madi@700_", "tpl-MADI700/anat/tpl-MADI700_"),
                (
                    r"^atlases/madi@700_(D99|INIA19)\.",
                    r"tpl-MADI700/anat/tpl-MADI700_atlas-\1_dseg.",
                ),
                (
                    r"^segmentation/madi@700_(label-(?:csf|gm|wm)|desc-brain)"
                    r"_mask\.",
                    r"tpl-MADI700/anat/tpl-MADI700_\1_mask.",
                ),
                (r"^(\w+)/madi@700_", r"tpl-MADI700/\1/madi700_"),
            ),
            bidsignore=_TEMPLATE_IGNORED,
        ),
    ),
    spaces={
        # (the T1w image of the subject: the masks of brain_extraction)
        "orig": "bids:raw:sub-{sub}/anat/sub-{sub}_T1w.nii.gz",
        "NMTv2": _NMT_V2,
        "NMTv2asym": _NMT_V2,
        "MADI700": "bids:madi700-template:tpl-MADI700/anat/"
        "tpl-MADI700_T1w.nii.gz",
    },
)

# ----------------------------------------------------------------------
#   Batch E: Utrecht (40 primate species, read from the subject labels)
# ----------------------------------------------------------------------

#: The species of the INDI page of the collection (NCBI names)
_UTRECHT_SPECIES = (
    "Microcebus murinus",
    "Galago senegalensis",
    "Eulemur coronatus",
    "Aotus lemurinus griseimembra",
    "Aotus trivirgatus boliviensis",
    "Ateles fusciceps robustus",
    "Lagothrix lagotricha",
    "Callimico goeldii",
    "Callithrix geoffroyi",
    "Callithrix jacchus",
    "Callithrix penicillata",
    "Callithrix pygmaea",
    "Cebus apella",
    "Leontopithecus rosalia",
    "Saguinus fuscicollis weddelli",
    "Saguinus imperator",
    "Saguinus midas",
    "Saguinus oedipus",
    "Saimiri boliviensis",
    "Saimiri sciureus",
    "Pithecia pithecia",
    "Cercopithecus hamlyni",
    "Cercopithecus mitis albogularis",
    "Cercopithecus nictitans",
    "Colobus guereza",
    "Erythrocebus patas",
    "Lophocebus albigena",
    "Macaca arctoides",
    "Macaca fascicularis",
    "Macaca fuscata",
    "Macaca mulatta",
    "Macaca nemestrina",
    "Macaca nigra",
    "Macaca silenus",
    "Macaca sylvana",
    "Mandrillus sphinx",
    "Papio hamadryas",
    "Gorilla gorilla gorilla",
    "Pan paniscus",
    "Pan troglodytes troglodytes",
)

# Sampled: the first 32 MB of `utrecht.tar.gz` (2019-06): one T1w of the
# first subject, `sub-032224PanTroglodytesTroglodytes/ses-001/anat/
# sub-032224PanTroglodytesTroglodytes_ses-001_acq-TR30_T1w.nii.gz` (the
# first member is 120 MB). The subject labels hold the species: written
# `sub-032224` with the species in `participants.tsv` (`label_species`;
# a label that does not match keeps its label, species `n/a`). The
# bucket also holds `NINPBBUtrecht.tar.gz` (2018-09, 600 kB larger), an
# older copy whose first 8 MB are those of `utrecht.tar.gz` but for
# folder dates: the owner chose `utrecht` (its page name is an alias);
# their full listings are not compared (a maintainer step).
UTRECHT = Collection(
    site="utrecht",
    title="NIN Primate Brain Bank / Utrecht University",
    page="NINPBBUtrecht.html",
    archives=("utrecht.tar.gz",),
    wrapper="site-utrecht",
    species=_UTRECHT_SPECIES,
    licence=_NC,
    keys=("T1w",),
    label_species=r"(?P<label>[0-9]{6})(?P<species>(?:[A-Z][a-z]+)+)",
    summary=(
        "Anatomical MRI (T1w) of the post-mortem brains of 51 primates of "
        "40 species, from lemurs to great apes, loaned by the Netherlands "
        "Institute for Neuroscience Primate Brain Bank (brains of animals "
        "that died of natural causes or were euthanised for other "
        "reasons), scanned at Utrecht University, most of them in "
        "Fomblin. The species of each subject is in its label in the "
        "archive."
    ),
    sample="51 individuals of 40 species, 3.2-45 years, 0.05-43 kg, "
    "27 male, 24 female",
    scanner="Varian 9.4 T small-bore (50 individuals), Siemens Magnetom "
    "Trio 3 T (1 individual)",
    investigators=(
        "Ana F. Navarrete",
        "Erwin L.A. Blezer",
        "Orlin S. Todorov",
        "Patrik Lindenfors",
        "Kevin N. Laland",
        "Simon M. Reader",
    ),
    acknowledgements=(
        "We thank the Netherlands Institute of Neuroscience Primate Brain "
        "Bank (PBB) for permission to scan the reported brains, Dr. Corbert "
        "van Eden, PBB coordinator, and Dr. Ido Toxopeus for his support of "
        "the early PBB. For advice on measurements, we thank Dr. Chet "
        "Sherwood, Dr. Alexandra de Sousa, Dr. Atsushi Iriki, and Dr. Scott "
        "Fears."
    ),
    funding=(
        "John Templeton Foundation",
        "Canada Foundation for Innovation",
        "Anna-Greta och Holger Crafoords Stiftelse",
    ),
    citations=(
        Citation(
            "Navarrete AF, Blezer ELA, Pagnotta M, de Viet ESM, Todorov OS, "
            "Lindenfors P, Laland KN, Reader SM. Primate brain anatomy: New "
            "volumetric MRI measurements for neuroanatomical studies. Brain "
            "Behav Evol 91:1-9, 2018 (PubMed 29894995)."
        ),
    ),
    aliases=("NINPBBUtrecht",),
    column_notes={
        "species": (
            "From the subject label of the archive "
            "(`sub-032224PanTroglodytesTroglodytes`: Pan troglodytes "
            "troglodytes, subject `sub-032224`)"
        )
    },
)


# ----------------------------------------------------------------------
#   P9: a collection of derivatives only (AFNI datasets)
# ----------------------------------------------------------------------

# Listed in full (`tests/data/prime/georgetown.txt`): `Archakov2020/`, a
# readme (which sub-brick makes which figure of the paper) and, for each
# of the two monkeys (`Do`, `Ra`), AFNI `+orig` datasets: `<M>_Anatom`
# (the anatomical underlay: by its HISTORY_NOTE, the D99 template warped
# to the native space of the monkey), `<M>_AtlasSegm` (the D99 atlas in
# that space, `.BRIK.gz`, with its ATLAS_LABEL_TABLE), `<M>_Stats` (32
# sub-bricks of 3dREMLfit: coefficients, t, F, R^2; the runs are named
# `piano` in the history), and `Ra_StatsEarly` (early training). No raw
# image: the collection is the derivative dataset `archakov2020`. The
# page links the table of another collection (amu.csv) as its sample
# description: the bundled table is written by hand from the page's
# prose (Ra male, Do female).
_ARCHAKOV = Citation(
    "Archakov D, DeWitt I, Kuśmierek P, Ortiz-Rios M, Cameron D, Cui D, "
    "Morin EL, VanMeter JW, Sams M, Jääskeläinen IP, Rauschecker JP. "
    "Auditory representation of learned sound sequences in motor regions "
    "of the macaque brain. Proc Natl Acad Sci U S A, 2020.",
    "10.1073/pnas.1915610117",
)
_STATS = (
    "Unthresholded statistical maps of the functional data (AFNI "
    "3dREMLfit, in the order of the archive: `Full_R^2`, `Full_Fstat`, "
    "then the coefficient, t statistic and R^2 of each regressor and "
    "contrast: self, other, novel, performance, all_stim, self-other, "
    "self-novel, other-novel, SO-N, S-ON)"
)
GEORGETOWN = Collection(
    site="georgetown",
    title="Georgetown University",
    page="georgetown.html",
    archives=("georgetown.tar.gz",),
    wrapper="Archakov2020",
    species="Macaca mulatta",
    licence=_NC,
    kind="derivative",
    afni_name="archakov2020",
    keys=("underlay", "atlas", "stats"),
    width=None,
    # (the native space of each monkey: its underlay, as for the
    # derivatives of a raw collection, `Collection.spatial_reference`)
    spaces={
        "orig": "sub-{sub}/anat/sub-{sub}_space-orig_desc-underlay_T1w.nii.gz"
    },
    afni=(
        AfniOutput(
            "Anatom",
            "underlay",
            "anat/space-orig_desc-underlay_T1w",
            "Anatomical underlay of the figures of the paper: by its AFNI "
            "history, the D99 template warped to the native space of the "
            "monkey (no skull: a brain template)",
            sidecar={"SkullStripped": True},
        ),
        AfniOutput(
            "AtlasSegm",
            "atlas",
            "anat/space-orig_atlas-D99_dseg",
            "The D99 macaque atlas, aligned to the native space of the "
            "monkey (AFNI 3dNwarpApply, nearest neighbour)",
            atlas="D99",
        ),
        AfniOutput(
            "Stats",
            "stats",
            "func/task-piano_space-orig_desc-trained_stats",
            _STATS + "; the monkey fully trained",
            figures={
                "all_stim#0_Tstat": "Fig. 2",
                "S-ON#0_Tstat": "Fig. 3b,f and 4a,c",
                "self-other#0_Tstat": "Fig. S3a,b and S5a,b (SP vs NSP); "
                "Fig. S7a (Ra, fully trained)",
                "self-novel#0_Tstat": "Fig. S3a,b and S5a,b (SP vs UF)",
                "performance#0_Tstat": "Fig. S4a (Ra only)",
            },
        ),
        AfniOutput(
            "StatsEarly",
            "stats",
            "func/task-piano_space-orig_desc-early_stats",
            _STATS + "; early in the training (Ra only)",
            figures={"self-other#0_Tstat": "Fig. S7a (Ra, early training)"},
        ),
    ),
    summary=(
        "Derivatives of the fMRI study of Archakov et al. (2020) of two "
        "rhesus macaques (Do and Ra), awake, performing an auditory "
        "discrimination task: for each monkey, an anatomical underlay, the "
        "D99 atlas aligned to it, and unthresholded statistical maps of "
        "the functional data (32 volumes), plus a map of an early stage "
        "of training for Ra; the files that make the figures of the "
        "paper. The raw images are not shared: the collection is a "
        "derivative dataset."
    ),
    sample="2 monkeys, 1 male, 1 female; from the INDI page: Ra, male, "
    "8-13 years; Do, female, 6-9 years (data collected over several "
    "years)",
    investigators=(
        "Denis Archakov",
        "Iain DeWitt",
        "Paweł Kuśmierek",
        "Michael Ortiz-Rios",
        "John W. VanMeter",
        "Mikko Sams",
        "Iiro P. Jääskeläinen",
        "Josef P. Rauschecker",
    ),
    acknowledgements=(
        "Elyse Morin, Ding Cui, and Dr. Daniel Cameron contributed to the "
        "data acquisition and/or analysis. We thank Drs. Max Riesenhuber, "
        "Peter Turkeltaub, Xiong Jiang and Ms. Jessica Jacobs for comments "
        "on the manuscript, Dr. Lars Rogenmoser for advice on EMG "
        "recordings, and Jeff Bloch for help with data collection and "
        "analysis."
    ),
    funding=(
        "NIH R01DC014989",
        "NSF PIRE-OISE-0730255",
        "Academy of Finland #276643",
    ),
    citations=(_ARCHAKOV,),
    column_notes={
        "sex": (
            'From the prose of the INDI page of the collection ("Ra: male", '
            '"Do: female"; '
            "https://fcon_1000.projects.nitrc.org/indi/PRIME/georgetown.html)"
        )
    },
)


# ----------------------------------------------------------------------
#   P10: the encrypted collections
# ----------------------------------------------------------------------
#
# Their archives on the bucket (`<name>_encrypted.tar.gz`) are encrypted
# with a password that INDI gives after a data use agreement (or a
# click-through agreement): harvest downloads them and says how to get
# the password and decrypt them; roast reads the decrypted copy
# (`Collection.decrypted_name`, or `--decrypted`), never the ciphertext,
# and brainspresso never asks for, stores or sends a password. Their
# contents were never seen (the ciphertext cannot be read): the keys are
# the modalities of the table of collections of the PRIME-DE page, and
# the tree may be in any one folder (`wrapper=ANY`); the roast uses the
# generic repairs only. Facts are from the INDI pages.

#: The custom data use agreement of INDI collections (NIMH, CarMeN)
_DUA = "LicenseRef-PRIME-DE-DUA"
_DUA_NAME = "Custom data usage agreement (INDI)"
_DUA_TERMS = (
    "Users must complete a data usage agreement (DUA) prior to gaining "
    "access to the data; contributors can customize the agreement as they "
    "see fit, including determining whether or not signatures from "
    "authorized institutional official are required prior to executing "
    "the DUA"
)
_CMI = "CMIDataUsage@childmind.org"

NIMH = Collection(
    site="nimh",
    title="National Institute of Mental Health (Leopold & Russ)",
    page="nimh1.html",
    archives=("NIMH_encrypted.tar.gz",),
    wrapper=ANY,
    species="Macaca mulatta",
    licence=_DUA,
    licence_name=_DUA_NAME,
    licence_url=f"{FILES}/DUA_PRIME_NIMH_Leopold.pdf",
    licence_terms=_DUA_TERMS,
    access="encrypted",
    password=(
        f"Complete its data usage agreement and send it to {_CMI} "
        f"for the password"
    ),
    agreement=f"{FILES}/DUA_PRIME_NIMH_Leopold.pdf",
    keys=("T1w", "T2w", "bold"),
    summary=(
        "Anatomical (T1w MDEFT, T2w FLASH) and functional MRI (resting "
        "state and naturalistic viewing, with MION) of 3 awake rhesus "
        "macaques, scanned at the National Institute of Mental Health. "
        "The archive is encrypted."
    ),
    sample="3 monkeys, 5-7 years, 7-8 kg, 1 male, 2 female",
    scanner=(
        "Bruker BioSpec vertical 4.7 T, Bruker S380 gradient coil, "
        "eight-channel transmit and receive coil (Rapid MR "
        "International)"
    ),
    investigators=("David Leopold", "Brian Russ"),
    acknowledgements=(
        "We would like to thank Frank Ye, Charles Zhu, and Katy Smith for "
        "invaluable assistance during the collection of these data sets."
    ),
    funding=(
        "This data repository was supported by the Intramural Research "
        "Program of the National Institute of Mental Health (ZIAMH002838 "
        "and ZIAMH002898)",
    ),
    ethics=(
        "All procedures were approved by the Animal Care and Use Committee "
        "of the US National Institutes of Health (National Institute of "
        "Mental Health) and followed US National Institutes of Health "
        "guidelines",
    ),
    citations=(
        Citation(
            "Russ BE, Leopold DA. Functional MRI mapping of dynamic visual "
            "features during natural viewing in the macaque. Neuroimage "
            "109:84-94, 2015."
        ),
        Citation(
            "Russ BE, Kaneko T, Saleem KS, Berman RA, Leopold DA. Distinct "
            "fMRI Responses to Self-Induced versus Stimulus Motion during "
            "Free Viewing in the Macaque. J Neurosci 36:9580-9589, 2016."
        ),
        Citation(
            "Park SH, Russ BE, McMahon DBT, Koyano KW, Berman RA, Leopold "
            "DA. Functional Subpopulations of Neurons in a Macaque Face "
            "Patch Revealed by Single-Unit fMRI Mapping. Neuron, 2017."
        ),
    ),
    aliases=("nimh1",),
    phenotypes=(
        Phenotype(
            file="NIMH-L.csv",
            sha256="f8ff46317600ab09999b5d1fc24abb11"
            "c852b9cac4d2723f0c76a10fda1dd5d0",
            id="Subject ID",
            columns={
                "age": "Age (years)",
                "weight": "Weight (kg)",
                "sex": "Sex",
            },
        ),
    ),
)

NIMH_CT = Collection(
    site="nimh-ct",
    title="National Institute of Mental Health (Messinger)",
    page="nimh2.html",
    archives=("NIMH-CT_encrypted.tar.gz",),
    wrapper=ANY,
    species="Macaca mulatta",
    licence=_DUA,
    licence_name=_DUA_NAME,
    licence_url=f"{FILES}/DUA_PRIME_NIMH_Messinger.pdf",
    licence_terms=_DUA_TERMS,
    access="encrypted",
    password=(
        f"Complete its data usage agreement and send it to {_CMI} "
        f"for the password"
    ),
    agreement=f"{FILES}/DUA_PRIME_NIMH_Messinger.pdf",
    keys=("T1w", "bold"),
    summary=(
        "Anatomical (T1w MDEFT) and resting-state functional MRI (with "
        "MION) of 3 rhesus macaques, with morphometric data (cortical "
        "thickness) and the NIMH Macaque Template (NMT) package, from the "
        "National Institute of Mental Health. The archive is encrypted."
    ),
    sample="3 monkeys, 2 male, 1 female; from the INDI page: 6-8 years "
    "(73-107 months), 5.1-9.6 kg",
    scanner=(
        "Bruker vertical 4.7 T (resting state), Bruker horizontal "
        "4.7 T (anatomical scans), custom-built head coils"
    ),
    investigators=(
        "Adam Messinger",
        "Benjamin Jung",
        "Jakob Seidlitz",
        "Leslie Ungerleider",
    ),
    acknowledgements=(
        "The authors would like to acknowledge Benjamin Jung for compiling "
        "and aligning the data and putting it in BIDS format."
    ),
    funding=(
        "This work was funded by the Intramural Research Program of "
        "the NIMH (ZIC MH002899).",
    ),
    ethics=(
        "National Institutes of Mental Health Animal Care and Use Committee",
    ),
    citations=(
        Citation(
            "Seidlitz J, Sponheim C, Glen D, Ye FQ, Saleem KS, Leopold DA, "
            "Ungerleider L, Messinger A. A population MRI brain template and "
            "analysis tools for the macaque. NeuroImage, 2017."
        ),
    ),
    aliases=("nimh2",),
    # (a row per session, whose labels `session_1` are not those of the
    # archive, which was never seen: the bundled table, by hand, has a
    # row per subject with its species and sex)
    phenotypes=(
        Phenotype(
            file="NIMH-M.csv",
            sha256="6692341144db50e16f520ce009f0d3ad"
            "5c850484ee4a00e64d6ef6d7997bf1fa",
            id="Subject",
            curated=True,
        ),
    ),
)

OXFORD = Collection(
    site="oxford",
    title="University of Oxford",
    page="oxford.html",
    archives=("oxford_encrypted.tar.gz",),
    wrapper=ANY,
    species="Macaca mulatta",
    licence=_NC,
    licence_name="CC BY-NC-SA 4.0",
    licence_url="https://creativecommons.org/licenses/by-nc-sa/4.0/",
    licence_terms=(
        "Creative Commons Attribution-NonCommercial-ShareAlike 4.0: the "
        "standard INDI data sharing policy, which prohibits the use of the "
        "data for commercial purposes. The agreement of the collection "
        "also asks users not to report the scanner manufacturer (an "
        "agreement with the manufacturer), and to acknowledge that the "
        "data were originally obtained with the support of the Medical "
        "Research Council UK, the Biotechnology and Biological Sciences "
        "Research Council UK, and the Wellcome Trust"
    ),
    access="encrypted",
    password=(
        "Accept the agreement of the collection (do not report the "
        "scanner manufacturer; acknowledge the MRC, BBSRC and "
        "Wellcome Trust): its page then shows the password"
    ),
    agreement=f"{INDI_PAGES}/oxford_agreement.html",
    keys=("T1w", "bold"),
    summary=(
        "Anatomical (T1w MPRAGE) and resting-state functional MRI of 20 "
        "anaesthetised rhesus macaques, scanned at the Wellcome Centre for "
        "Integrative Neuroimaging, University of Oxford (the page also "
        "mentions diffusion data). The archive is encrypted."
    ),
    sample="20 monkeys, 2.41-6.72 years, 4.35-11.7 kg, 20 male",
    scanner=(
        "3 T (manufacturer not disclosed), four-channel phased-array "
        "coil with a local transmission coil (Windmiller Kolster "
        "Scientific)"
    ),
    investigators=(
        "Jerome Sallet",
        "Rogier B. Mars",
        "Matthew F.S. Rushworth",
    ),
    acknowledgements="We thank Urs Schuffelgen for his help processing "
    "these data.",
    funding=(
        "The Oxford data acquisition and release was made possible thanks "
        "to core funding from the Wellcome Trust and individual grants "
        "from the Wellcome Trust, Royal Society, Medical Research Council "
        "UK, and the Biotechnology and Biological Sciences Research "
        "Council UK",
    ),
    ethics=(
        "Protocols for animal care, magnetic resonance imaging, and "
        "anaesthesia were carried out under authority of personal and "
        "project licenses in accordance with the UK Animals (Scientific "
        "Procedures) Act 1986",
    ),
    citations=(
        Citation(
            "Noonan MP, Sallet J, Mars RB, Neubert FX, O'Reilly JX, Andersson "
            "JL, Mitchell AS, Bell AH, Miller KL, Rushworth MFS. A neural "
            "circuit covarying with social hierarchy in macaques. PLoS Biol "
            "12:e1001940, 2014.",
            "10.1371/journal.pbio.1001940",
        ),
    ),
    phenotypes=(
        Phenotype(
            file="oxford.csv",
            sha256="3889de175c5fef1cf2954b2895e87fdc"
            "06edbc2ec128b9064784b2ac9cd8b19e",
            id="Subject ID",
            columns={"age": "Age", "weight": "Weight", "sex": "Sex"},
            extra={
                "scan_date": (
                    "Scan date",
                    "Date of the scan (month/day/"
                    "year), as in the table of the "
                    "INDI page",
                )
            },
        ),
    ),
)

CARMEN_LYON = Collection(
    site="carmen-lyon",
    title="Université de Lyon - CarMeN Laboratory",
    page="carmen-lyon.html",
    archives=("carmen_lyon_encrypted.tar.gz",),
    wrapper=ANY,
    species="Macaca fascicularis",
    licence=_DUA,
    licence_name=_DUA_NAME,
    licence_url=f"{FILES}/DUA_PRIME_CARMEN_LYON.docx",
    licence_terms=_DUA_TERMS,
    access="encrypted",
    password=(
        f"Complete its data usage agreement and send it to the "
        f"principal investigator (Emmanuelle Canet-Soulas) and to "
        f"{_CMI} for the password"
    ),
    agreement=f"{FILES}/DUA_PRIME_CARMEN_LYON.docx",
    keys=("T1w", "T2w", "dwi"),
    width=2,
    session_width=2,
    summary=(
        "The PREMISE database: structural (T1w, T2w, T2*w, FLAIR, TOF), "
        "diffusion and perfusion MRI and PET ([15O]H2O, [11C]PK11195) of "
        "20 anaesthetised cynomolgus macaques, on a hybrid PET-MRI scanner "
        "at CERMEP, Lyon. The archive is encrypted; its keys are the "
        "modalities of the table of collections of the PRIME-DE page."
    ),
    sample="20 monkeys, 5-7 years, 20 male",
    scanner=(
        "Siemens Biograph mMR PET-MRI 3 T, 6-channel phased-array "
        "head coil and two 110 mm loop coils"
    ),
    investigators=(
        "Emmanuelle Canet-Soulas",
        "Justine Debatisse",
        "Oceane Wateau",
        "Nicolas Costes",
        "Inés Mérida",
        "Sophie Lancelot",
        "Jean-Baptiste Langlois",
        "Christelle Léon",
        "Omer Faruk Eker",
        "Tae-Hee Cho",
        "Lucie Chalet",
        "Guillaume Becker",
    ),
    acknowledgements=(
        "We acknowledge the IRIS team, the RHU MARVELOUS and its "
        "Scientific Advisory Board for fruitful discussions. The authors "
        "would like to express their gratitude to Cynbiose SAS scientific "
        "leadership, Joachim Confais and Hugues Contamin."
    ),
    funding=(
        "ANR CYCLOPS and CMRO2 (ANR-15-CE17-0020 and ANR-21-CE17-0028)",
        "RHU MARVELOUS (ANR-16-RHUS-0009) of Lyon University, under the "
        "Investissements d'Avenir program of the French National Research "
        "Agency (ANR)",
        "The Ph.D. salary of LC (Cifre, Olea Medical) is co-funded by the "
        "French Ministry of Higher Education and Research (ANRT)",
        "Equipex LILI (Lyon Integrated Life Imaging: hybrid MR-PET "
        "ANR-11-EQPX-0026)",
    ),
    ethics=(
        "Project authorized by the French Ministry for Higher Education "
        "and Research (APAFIS#4702 and 8901) in accordance with the French "
        "transposition texts of Directive 2010/63/UE, based on ethical "
        "evaluation by the Animal Welfare Body of Cynbiose, the Ethics "
        "Committees of VetAgro-Sup and the French Committee on the Ethics "
        "of Experiments in Animals (C2EA) CELYNE registered at the "
        "national level as C2EA number 42",
    ),
    citations=(
        Citation(
            "Chalet L, Debatisse J, Wateau O, Boutelier T, Wiart M, Costes "
            "N, Merida I, Redouté J, Langlois JB, Lancelot S, Léon C, Cho "
            "TH, Mechtouff L, Eker O, Nighoghossian N, Canet-Soulas E, "
            "Becker G. PREMISE: A database of 20 Macaca Fascicularis "
            "PET/MRI brain imaging available for research. bioRxiv "
            "2023.03.03.530981, 2023.",
            "10.1101/2023.03.03.530981",
        ),
        Citation(
            "Becker G, Debatisse J, Rivière M, Crola Da Silva C, "
            "Beaudoin-Gobert M, Eker O, Wateau O, Cho TH, Wiart M, "
            "Tremblay L, Costes N, Mérida I, Redouté J, Léon C, Langlois "
            "JB, Le Bars D, Lancelot S, Nighoghossian N, Mechtouff L, "
            "Canet-Soulas E. Spatio-Temporal Characterization of Brain "
            "Inflammation in a Non-human Primate Stroke Model Mimicking "
            "Endovascular Thrombectomy. Neurotherapeutics 20(3):789-802, "
            "2023.",
            "10.1007/s13311-023-01368-2",
        ),
        Citation(
            "Debatisse J, et al. PET-MRI nanoparticles imaging of "
            "blood-brain barrier damage and modulation after stroke "
            "reperfusion. Brain Commun 2(2):fcaa193, 2020.",
            "10.1093/braincomms/fcaa193",
        ),
        Citation(
            "Debatisse J, Wateau O, Cho T-H, et al. A non-human primate "
            "model of stroke reproducing endovascular thrombectomy and "
            "allowing long-term imaging and neurological read-outs. J "
            "Cereb Blood Flow Metab 41(4):745-760, 2021.",
            "10.1177/0271678X20921310",
        ),
    ),
    phenotypes=(
        Phenotype(
            file="carmen-lyon_participants.csv",
            sha256="a4a7b98bba8cf8bfd70f23f3166848ee"
            "940413b232579d0def1c060bcf6a9e4d",
            id="participant_id",
            columns={"species": "species", "age": "age", "sex": "sex"},
            extra={
                "weight_ses01": (
                    "weight-ses-01",
                    "Body weight at the first "
                    "session (kg), as in the "
                    "table of the INDI page",
                ),
                "weight_ses02": (
                    "weight-ses-02",
                    "Body weight at the second "
                    "session (kg; `n/a`: no "
                    "second session, 0 in the "
                    "table of the INDI page)",
                ),
                "study_year": (
                    "study_year",
                    "Year of the study of the "
                    "subject, as in the table of the "
                    "INDI page",
                ),
            },
            values={"weight_ses02": {"0": ""}},
        ),
    ),
)

UCDAVIS_AMARAL = Collection(
    site="ucdavis-amaral",
    title="University of California, Davis (Amaral and Bennett)",
    page="ucdavis-2.html",
    archives=("uc_davis-amaral_bennett_encrypted.tar.gz",),
    wrapper=ANY,
    species="Macaca mulatta",
    licence=_NC,
    access="encrypted",
    password=(
        "Contact the principal investigators of the collection, or "
        "complete a data usage agreement, for the password (the "
        "PRIME-DE download page; the INDI page of the collection "
        "says no more)"
    ),
    keys=("T1w", "T2w", "fmap", "dwi"),
    summary=(
        "Longitudinal anatomical (T1w, T2w), field map and diffusion MRI "
        "of anaesthetised rhesus macaques of two cohorts born at the "
        "California National Primate Research Center, scanned from 1 week "
        "to 5 years of age (2007 cohort, with 9 adults) or to 1-2 years "
        "(2009 cohort). The archive is encrypted."
    ),
    sample="47 monkeys, 24 male, 23 female; from the INDI page: 56 "
    "macaques (2007 cohort: 28, 2009 cohort: 19, and 9 animals "
    "scanned at 2 years)",
    scanner=(
        "Siemens Tim Trio 3 T, 32-channel head coil (2007 cohort); "
        "GE Genesis Signa 1.5 T, 3-inch knee/surface coil (2009 "
        "cohort)"
    ),
    investigators=("David G. Amaral", "Julia Scott", "Jeffrey Bennett"),
    acknowledgements=(
        "We would like to thank the CNPRC staff and scanner operators "
        "Kelly Wells and Sarah Liston."
    ),
    funding=("NIH NS16980", "NIH R37 MH 57502", "NIH R01MH041479"),
    ethics=(
        "All scans were performed with approval of the University of "
        "California Davis, Institutional Animal Care and Use Committee "
        "(IACUC) protocol numbers: 12139, 15275, 16870, 16135, and 17774",
    ),
    citations=(
        Citation(
            "Grayson DS, Bliss-Moreau E, Bennett J, Lavenex P, Amaral DG. "
            "Neural Reorganization Due to Neonatal Amygdala Lesions in the "
            "Rhesus Monkey: Changes in Morphology and Network Structure. "
            "Cereb Cortex 27(6):3240-3253, 2017."
        ),
        Citation(
            "Hunsaker MR, Amaral DG. A semi-automated pipeline for the "
            "segmentation of rhesus macaque hippocampus: validation across "
            "a wide age range. PLoS One 9(2):e89456, 2014.",
            "10.1371/journal.pone.0089456",
        ),
        Citation(
            "Hunsaker MR, Scott JA, Bauman MD, Schumann CM, Amaral DG. "
            "Postnatal development of the hippocampus in the Rhesus "
            "macaque (Macaca mulatta): a longitudinal magnetic resonance "
            "imaging study. Hippocampus 24(7):794-807, 2014."
        ),
        Citation(
            "Schumann CM, Scott JA, Lee A, Bauman MD, Amaral DG. Amygdala "
            "growth from youth to adulthood in the macaque monkey. J Comp "
            "Neurol 527(18):3034-3045, 2019."
        ),
        Citation(
            "Scott JA, Grayson D, Fletcher E, Lee A, Bauman MD, Schumann "
            "CM, Buonocore MH, Amaral DG. Longitudinal analysis of the "
            "developing rhesus monkey brain using magnetic resonance "
            "imaging: birth to adulthood. Brain Struct Funct "
            "221(5):2847-71, 2016."
        ),
    ),
    aliases=("ucdavis-2",),
    # (a row per scan age, whose sessions in the archive are not known:
    # the bundled table, by hand, has a row per subject with its sex and
    # cohort)
    phenotypes=(
        Phenotype(
            file="ucdavis-2.csv",
            sha256="7232db62224f7f28a6a4d16269c19f45"
            "44552b112b17335ffa61d83b191e6f72",
            id="ID",
            extra={
                "cohort": (
                    "Cohort",
                    "Birth cohort of the subject (2007 or "
                    "2009), as in the table of the INDI "
                    "page",
                )
            },
            curated=True,
        ),
    ),
)

#: site -> collection
COLLECTIONS: dict[str, Collection] = {
    c.site: c
    for c in sorted(
        (
            AMU,
            CALTECH,
            ECNU,
            ECNU_CHEN,
            ION,
            ISCMJ,
            LYON,
            MCGILL,
            MOUNTSINAI_P,
            MOUNTSINAI_S,
            NEUROSPIN,
            NEWCASTLE,
            NIN,
            NKI,
            OHSU,
            OXFORD_PM,
            PRINCETON,
            ROCHESTER,
            ROCKEFELLER,
            SBRI,
            UCDAVIS,
            UMINN,
            UWMADISON,
            UWO,
            # batches D and E
            MADI700,
            UTRECHT,
            # P9 (derivatives) and P10 (encrypted)
            GEORGETOWN,
            CARMEN_LYON,
            NIMH,
            NIMH_CT,
            OXFORD,
            UCDAVIS_AMARAL,
        ),
        key=lambda c: c.site,
    )
}
