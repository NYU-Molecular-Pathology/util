#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Parsing and validation for Illumina BCL Convert SampleSheet.csv files.
"""
import os
import re
import csv
from collections import defaultdict
import json
import xml.etree.ElementTree as ET
import hashlib
import socket

class BCLConvertFile(object):
    """
    Parser for BCL Convert SampleSheet.csv files (FileFormatVersion 2).

    Expects sections such as [Header], [Reads], [BCLConvert_Settings], and
    [BCLConvert_Data]. Cloud sections are ignored.

    Examples
    --------
    Example usage::

        x = "SampleSheet.csv"
        y = samplesheet_bclconvert.BCLConvertFile(path = x)
        y.data['BCLConvert_Data']['Samples']
        y.isValid(_raise = True)
    """
    def __init__(self, path, debug = False):
        self.path = path
        self.data = self.load_data(path = self.path)
        self.validations = self.get_validations()

        with open(path, 'rb') as f:
            self.md5 = hashlib.md5(f.read()).hexdigest()

        self.meta = {
        'Sheet_file': os.path.basename(self.path),
        'Sheet_path': os.path.realpath(self.path),
        'Sheet_givenpath': self.path,
        'Sheet_md5': self.md5,
        'Sheet_host': socket.gethostname()
        }


    def load_data(self, path = None):
        """
        Parse section headers and sample rows into a nested dict.

        Parameters
        ----------
        path: str
            Path to SampleSheet.csv.

        Returns
        -------
        dict
            Parsed sections; sample rows are under BCLConvert_Data['Samples'].
        """
        IGNORE_SECTIONS = {'Cloud_Settings', 'Cloud_Data'}

        if not path:
            path = self.path
        data = defaultdict(dict)
        with open(path) as f:
            i = 0
            key = None
            for line in f:
                # check for key line
                if line.startswith('['):
                    # parse section name; e.g. "[Header],,,," -> "Header"
                    key = re.sub(r'^\[(.*)\].*$', r'\1', line.strip())
                    if key not in IGNORE_SECTIONS:
                        data[key]['line'] = i
                else:
                    if key and key not in IGNORE_SECTIONS and key != "Data": 
                    # parse the line as an entry for the last active key
                        parts = line.strip().split(',')
                        if len(parts) > 0:
                            # first entry is the name of the values on the line
                            line_key = parts.pop(0)
                            # make sure its not an empty line
                            if line_key != '':
                                # check if there are any entries left that are not empty spreadsheet cells
                                if len([ p for p in parts if p != '' ]) > 0:
                                    data[key][line_key] = parts.pop(0)
                                else:
                                    data[key][line_key] = None
                i += 1

        # get sample rows from [BCLConvert_Data]
        data_line = data['BCLConvert_Data']['line']
        data['BCLConvert_Data']['Samples'] = []
        with open(path) as f:
            for i in range(data_line + 1):
                next(f)
            reader = csv.DictReader(f)
            for row in reader:
                if row['Sample_ID'].startswith('['):  # hit a new section
                    break
                data['BCLConvert_Data']['Samples'].append(row)
        return(data)

    def flatten(self):
        """
        Return sample rows merged with [Header], [Reads], and [BCLConvert_Settings].
        """
        dicts = []
        for d in self.data['BCLConvert_Data']['Samples']:
            newdict = dict((k, v) for k, v in d.items())
            if 'Header' in self.data:
                newdict.update(self.data['Header'])
            if 'Reads' in self.data:
                newdict.update(self.data['Reads'])
            if 'BCLConvert_Settings' in self.data:
                newdict.update(self.data['BCLConvert_Settings'])
            newdict.update(self.meta)
            dicts.append(newdict)
        return(dicts)


    def validate_lines(self):
        """
        Check each line for characters outside the permitted SampleSheet set.

        Validation stops at [Cloud_Settings]; Cloud sections are not checked.

        Returns
        -------
        dict
            Mapping of offending lines to lists of illegal characters.
        """
        # ~~~~~~~~~~~~~~ VALIDATION CRITERIA ~~~~~~~~~~~~~~~~~~~~ #
        permitted_in_file_chars = (
        '\n', '\r', ' ', "!", '"', "#", "$", "%", "&", "'", "(", ")", "*", "+", ",", "-", ".", "/",
        "0", "1", "2", "3", "4", "5", "6", "7", "8", "9",
        ":", ";", "<", "=", ">", "?", "@",
        "A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P",
        "Q", "R", "S", "T", "U", "V", "W", "X", "Y", "Z",
        "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p",
        "q", "r", "s", "t", "u", "v", "w", "x", "y", "z",
        "[", "]", "^", "_", "`", "{", "|", "}", "~",
        "\\" # \
        )
        permitted_in_file_codes = tuple([ ord(i) for i in permitted_in_file_chars ])
        """
        Valid Sample Sheet files are encoded in unicode transformation format, 8 bit (UTF-8) without byte order mark (BOM). A specific list of characters is permitted in the file (Table 1).
        """
        # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~ #
        # check every line in the file for illegal characters
        illegal_lines = defaultdict(list)
        with open(self.path) as f:
            for line in f:
                if line.startswith('[Cloud'):   # skip Cloud sections
                    break
                for character in line:
                    if ( character not in permitted_in_file_chars ) or ( ord(character) not in permitted_in_file_codes ):
                        illegal_lines[line].append(character)
        return(illegal_lines)

    def validate_sampleIDs(self):
        """
        Validate Sample_ID values in [BCLConvert_Data] for allowed characters and length.

        Returns
        -------
        tuple
            (list of IDs over length limit, dict of ID to illegal characters)
        """
        # ~~~~~~~~~~~~~~ VALIDATION CRITERIA ~~~~~~~~~~~~~~~~~~~~ #
        permitted_in_Sample_ID_codes = (
        48, 49, 50, 51, 52, 53, 54, 55, 56, 57,
        65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90,
        97, 98, 99, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115, 116, 117, 118, 119, 120, 121, 122,
        45,
        95
        )
        permitted_in_Sample_ID_chars = tuple([ chr(i) for i in permitted_in_Sample_ID_codes ])
        Sample_ID_char_len_limit = 100
        """
        The field for the Sample_ID column has special character restrictions as only alphanumeric (ASCII codes 48-57, 65- 90, and 97-122), dash (ASCII code 45), and underscore (ASCII code 95) are permitted. The Sample_ID length is limited to 100 characters maximum.
        """
        # ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~ #

        # check every Sample_ID in [BCLConvert_Data]
        illegal_samples_len = []
        illegal_samples_char = defaultdict(list)
        samples = self.data['BCLConvert_Data']['Samples']
        for sample in samples:
            sample_ID = sample['Sample_ID']
            ID_length = len(sample_ID)
            if ID_length > Sample_ID_char_len_limit:
                illegal_samples_len.append(sample_ID)
            for character in sample_ID:
                if ( character not in permitted_in_Sample_ID_chars ) or ( ord(character) not in permitted_in_Sample_ID_codes ):
                    illegal_samples_char[sample_ID].append(character)
        return( illegal_samples_len, illegal_samples_char )

    def duplicated_sampleIDs(self):
        """
        Find duplicate Sample_ID values in [BCLConvert_Data].

        Returns
        -------
        list
            Duplicated Sample_ID values.
        """
        samples = [ x['Sample_ID'] for x in self.data['BCLConvert_Data']['Samples'] ]
        seen = {}
        dupes = []
        for sample in samples:
            if sample not in seen:
                seen[sample] = 1
            else:
                if seen[sample] == 1:
                    dupes.append(sample)
                seen[sample] += 1
        return(dupes)

    def get_validations(self):
        """
        Run all checks and return a summary dict with an any_errors flag.
        """
        illegal_lines = self.validate_lines()
        illegal_samples_len, illegal_samples_char = self.validate_sampleIDs()
        duplicated_samples = self.duplicated_sampleIDs()

        any_errors = False
        if len(illegal_lines.keys()) > 0:
            any_errors = True
        if len(illegal_samples_len) > 0:
            any_errors = True
        if len(illegal_samples_char.keys()) > 0:
            any_errors = True
        if len(duplicated_samples) > 0:
            any_errors = True
        validations = {
        'illegal_lines': illegal_lines,
        'illegal_samples_len': illegal_samples_len,
        'illegal_samples_char': illegal_samples_char,
        'duplicated_samples' : duplicated_samples,
        'any_errors': any_errors
        }
        return(validations)

    def isValid(self, _raise = False):
        """
        Return True if all validations passed; optionally raise ValueError.
        """
        if self.validations['any_errors'] == True:
            if _raise:
                raise ValueError("ERROR: Illegal characters or values present in samplesheet;\n{0}".format(self.validations))
            # samplesheet is not valid if errors are present
            return(False)
        elif self.validations['any_errors'] == False:
            return(True)
        else:
            raise ValueError("ERROR: Unrecognized value for self.validations['any_errors']: {0}".format(self.validations['any_errors']))

    def __repr__(self):
        return(self)
    def __str__(self):
        return(json.dumps(self.data))
    def __len__(self):
        return(len(self.data))

class RunParametersXML(object):
    """
    Parser for Illumina RunParameters.xml files.

    Examples
    --------
    Example usage::

        x = '/path/to/run/RunParameters.xml'
        y = samplesheet_bclconvert.RunParametersXML(path = x)
        y.data
        # {'InstrumentID': 'NB501073', 'ComputerName': 'NEXTSEQ', 'OutputFolder': 'T:\\180131_NB501073_0032_AHT5F3BGX3\\', 'RunStartDate': '180131', 'RunNumber': '32', 'IsPairedEnd': 'true', 'BaseSpaceRunId': '63794731', 'RunID': '180131_NB501073_0032_AHT5F3BGX3', 'RunFolder': 'D:\\Illumina\\NextSeq Control Software Temp\\180131_NB501073_0032_AHT5F3BGX3\\', 'LibraryID': 'NS18-4', 'ExperimentName': 'NS18-4'}
    """
    def __init__(self, path, keys = None):
        self.path = path
        if not keys:
            self.keys = ['RunID', 'ExperimentName', 'LibraryID', 'IsPairedEnd',
                        'InstrumentID', 'RunStartDate', 'ComputerName',
                        'BaseSpaceRunId', 'RunNumber', 'OutputFolder', 'RunFolder']
        self.data = self.load_data(path = self.path)

    def load_data(self, path = None, keys = None):
        """
        Load selected keys from a RunParameters.xml file.

        Parameters
        ----------
        path: str
            Path to RunParameters.xml.
        keys: list
            XML element names to extract.

        Returns
        -------
        dict
            Mapping of key names to text values (or None if missing).
        """
        if not path:
            path = self.path
        if not keys:
            keys = self.keys
        tree = ET.parse(path)
        root = tree.getroot()
        params_dict = {}
        for key in keys:
            # in case key not found return None
            try:
                params_dict[key] = root.find(key).text
            except:
                params_dict[key] = root.find(key)
        return(params_dict)


class SamplesFastqRawCSV(object):
    """
    Class for parsing a samples.fastq-raw.csv file generated by sns pipeline

    Examples
    --------
    Example usage::

        x = '/ifs/data/molecpathlab/NGS580_WES/NS17-02/results_2017-05-23_17-38-30/samples.fastq-raw.csv'
        y = samplesheet_bclconvert.SamplesFastqRawCSV(path = x)
        y.samples
        # ... list of samples ...

    """
    def __init__(self, path):
        self.path = path
        self.samples = self.load_samples(path = self.path)

    def load_samples(self, path = None):
        """
        Load unique sample IDs from a samples.fastq-raw.csv file.

        Parameters
        ----------
        path: str
            Path to samples.fastq-raw.csv.

        Returns
        -------
        list
            a list of the IDs for the samples in the sheet
        """
        if not path:
            path = self.path
        samples = set()
        with open(path) as f:
            for line in f:
                parts = line.strip().split(',')
                samples.add(parts[0])
        return(list(samples))

class SamplesPairsCSV(object):
    """
    Class for parsing a samples.pairs.csv file generated by sns pipeline

    Examples
    --------
    Example usage::

        x = '/ifs/data/molecpathlab/NGS580_WES/NS17-02/results_2017-05-23_17-38-30/samples.pairs.csv'
        y = samplesheet_bclconvert.SamplesPairsCSV(path = x)
        y.pairs
        # ... list of samples pairs dicts ...

    """
    def __init__(self, path):
        self.path = path
        self.pairs = self.load_pairs(path = self.path)

    def load_pairs(self, path = None):
        """
        Load tumor-normal pairs from a samples.pairs.csv file.

        Parameters
        ----------
        path: str
            Path to samples.pairs.csv.

        Returns
        -------
        list
            Dicts with Normal and Tumor sample IDs.
        """
        if not path:
            path = self.path
        pairs = []
        with open(path) as f:
            reader = csv.DictReader(f, delimiter = ',')
            for row in reader:
                sample = {}
                sample['Normal'] = row['#SAMPLE-N']
                sample['Tumor'] = row['#SAMPLE-T']
                # clean the contents
                for key, value in sample.items():
                    if value == 'NA':
                        sample[key] = None
                pairs.append(sample)
        return(pairs)
