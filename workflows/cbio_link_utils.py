import os
import pandas as pd
from prefect import flow, task, get_run_logger
from datetime import datetime
from typing import Literal
from src.utils import file_dl, upload_to_s3

@task(log_prints=True, name="Generate IDC Link Out")
def generate_idc_link_out(sample_df_path, manifest_path):
    """Generate a data resource file for IDC pathology slide links.

    Args:
        sample_df_path (str): path to the sample data file
        manifest_path (str): path to the manifest file

    Returns:
        str: name of sample data resource file generated
    """
    logger = get_run_logger()

    logger.info("Generating IDC link out file")

    sample_df = pd.read_csv(sample_df_path, sep="\t", header=4)[['PATIENT_ID', 'SAMPLE_ID']]
    
    # add col of RESOURCE_ID set to IDC
    sample_df['RESOURCE_ID'] = 'PATHOLOGY_SLIDE'

    path_image_df = pd.read_excel(manifest_path, sheet_name="pathology_file")[['sample.sample_id', 'slim_url']].drop_duplicates()
    
    # filter out images with no slim url
    path_image_df = path_image_df.dropna(subset=['slim_url'])
    
    # merge dfs to samples with imaging data
    sample_df = sample_df.merge(path_image_df, left_on='SAMPLE_ID', right_on='sample.sample_id', how='inner')

    logger.info(f"Number of samples after merging with imaging data: {sample_df.shape[0]}")

    # drop sample.sample_id column
    sample_df = sample_df.drop(columns=['sample.sample_id'])

    # rename slim_url to URL
    sample_df = sample_df.rename(columns={'slim_url': 'URL'})

    # check for multiple records per SAMPLE_ID
    logger.warning(f"Number of samples with multiple images: {sample_df['SAMPLE_ID'].value_counts().loc[lambda counts: counts > 1].shape[0]}, check SAMPLE_IDs for duplicates")
    
    # save and name resource data file
    output_file = f"data_resource_sample_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
    sample_df.to_csv(output_file, sep="\t", index=False)
    return output_file

@task(log_prints=True, name="Generate C3DC Link Out")
def generate_c3dc_link_out(patient_clinical_file_path, manifest_path):

    logger = get_run_logger()

    logger.info("Generating C3DC link out file")

    patient_clinical_df = pd.read_csv(patient_clinical_file_path, sep="\t", header=4)[['PATIENT_ID']]

    patient_manifest_df = pd.read_excel(manifest_path, sheet_name="participant")

    # filter down patient_clinical_df to only include patients present in the manifest
    filtered_patient_clinical_df = patient_clinical_df[patient_clinical_df['PATIENT_ID'].isin(patient_manifest_df['participant_id'])]
    logger.info(f"Number of patients indexed in C3DC after filtering with manifest by participant_id: {filtered_patient_clinical_df.shape[0]}")

    # specify RESOURCE_ID for the filtered patients
    filtered_patient_clinical_df['RESOURCE_ID'] = "C3DC_PT_LINK"

    # generate URL by appending patient ID to a base URL
    base_url = "https://clinicalcommons.ccdi.cancer.gov/exploreParticipants?p_id="
    filtered_patient_clinical_df['URL'] = filtered_patient_clinical_df['PATIENT_ID'].apply(lambda x: base_url + x)

    output_file = f"data_resource_patient_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"

    filtered_patient_clinical_df.to_csv(output_file, sep="\t", index=False)
    return output_file

@task(log_prints=True, name="Generate C3DC Link Out for OpenPedCan")
def generate_open_ped_can_link_out(open_ped_can_manifest_path, c3dc_participants_list):
    return None

DropDownChoices = Literal["C3DC", "IDC", "OpenPedCan"]

@flow(name="CBio Link Outs", log_prints=True)
def cbio_link_out(choice: DropDownChoices, bucket: str, runner: str, sample_df_path: str=None, patient_clinical_file_path: str=None, manifest_path: str=None, open_ped_can_manifest_path: str=None, c3dc_participants_list: str=None):
    """Generates link out files for different data sources based on the choice.

    Args:
        choice (DropDownChoices): The data source choice for generating link out files.
        bucket (str): The S3 bucket to upload the generated link out files to.
        runner (str): The destination directory in bucket for output files.
        sample_df_path (str, optional): Path to data_clinical_sample file. Defaults to None.
        patient_clinical_file_path (str, optional): Path to data_clinical_patient file. Defaults to None.
        manifest_path (str, optional): Path to the CCDI DCC manifest XLSX file. Defaults to None.
        open_ped_can_manifest_path (str, optional): Path to the OpenPedCan reference file. Defaults to None.
        c3dc_participants_list (str, optional): Path to the C3DC participants list file. Defaults to None.
    """

    logger = get_run_logger()

    # for each choice, check that correspoinding inputs were provided
    if choice == "C3DC":
        if not patient_clinical_file_path:
            raise ValueError("patient_clinical_file_path is required for C3DC choice")
        if not manifest_path:
            raise ValueError("manifest_path is required for C3DC choice")
    elif choice == "IDC":
        if not sample_df_path:
            raise ValueError("sample_df_path is required for IDC choice")
        if not manifest_path:
            raise ValueError("manifest_path is required for IDC choice")
    elif choice == "OpenPedCan":
        if not open_ped_can_manifest_path:
            raise ValueError("open_ped_can_manifest_path is required for OpenPedCan choice")
        if not c3dc_participants_list:
            raise ValueError("c3dc_participants_list is required for OpenPedCan choice")

    logger.info(f"Generating link out files for choice: {choice}")

    if choice == "C3DC":

        logger.info("Downloading input files for C3DC choice")

        # download input files
        file_dl(bucket, patient_clinical_file_path)
        file_dl(bucket, manifest_path)

        # base file paths for input files
        patient_clinical_file_path = os.path.basename(patient_clinical_file_path)
        manifest_path = os.path.basename(manifest_path)
    
        op_file = generate_c3dc_link_out(patient_clinical_file_path, manifest_path)
        logger.info(f"Generated C3DC link out file: {op_file}")

    elif choice == "IDC":

        logger.info("Downloading input files for IDC choice")

        # download input files
        file_dl(bucket, sample_df_path)
        file_dl(bucket, manifest_path)

        # base file paths for input files
        sample_df_path = os.path.basename(sample_df_path)
        manifest_path = os.path.basename(manifest_path)

        op_file = generate_idc_link_out(sample_df_path, manifest_path)
        logger.info(f"Generated IDC link out file: {op_file}")

    elif choice == "OpenPedCan":

        logger.info("Downloading input files for OpenPedCan choice")

        # download input files
        file_dl(bucket, open_ped_can_manifest_path)
        file_dl(bucket, c3dc_participants_list)

        # base file paths for input files
        open_ped_can_manifest_path = os.path.basename(open_ped_can_manifest_path)
        c3dc_participants_list = os.path.basename(c3dc_participants_list)

        op_file = generate_open_ped_can_link_out(open_ped_can_manifest_path, c3dc_participants_list)
        logger.info(f"Generated OpenPedCan link out file: {op_file}")

    # upload the generated link out file
    upload_to_s3(
        op_file,
        bucket,
        runner,
    )
    