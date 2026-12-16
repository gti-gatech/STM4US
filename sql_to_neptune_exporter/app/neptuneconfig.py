import os
import re


# Edge labels (from Lambda params.py)
LABELS = {
    'SIDEWALK': 'GT/CE-SIDEWALK',
    'DEFECT': 'GT/CE-SIDEWALK-DEFECT',
    'RAMP': 'GT/CE-SIDEWALK-RAMP',
    'CURB_CUT': 'GT/CE-SIDEWALK-CURB-CUT',
    'CROSSING': 'GT/CE-SIDEWALK-CROSSING',
    'BUS_STOP': 'GT/CE-SIDEWALK-BUS-STOP'
}

# Node labels
NODE_LABELS = {
    'OSM_NODE': 'OSM-NODE',
    'DEFECT': 'GT/CE-SIDEWALK-DEFECT',
    'RAMP': 'GT/CE-SIDEWALK-RAMP',
    'CURB_CUT': 'GT/CE-SIDEWALK-CURB-CUT',
    'CROSSING': 'GT/CE-SIDEWALK-CROSSING',
    'BUS_STOP': 'GT/CE-SIDEWALK-BUS-STOP'
}

# Dataset ID
DATASET_ID = os.environ.get('DATASET_ID', 'area-1').strip() or 'area-1'
if not re.fullmatch(r'[A-Za-z0-9._:-]{1,128}', DATASET_ID):
    raise ValueError('DATASET_ID contains unsupported characters or is too long')

# Neptune column type annotations
NEPTUNE_TYPES = {
    'string': ':String(single)',
    'int': ':Int(single)',
    'long': ':Long(single)',
    'double': ':Double(single)',
    'float': ':Float(single)',
    'date': ':Date(single)'
}
