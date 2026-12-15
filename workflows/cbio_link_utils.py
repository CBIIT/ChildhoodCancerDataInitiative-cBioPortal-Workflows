import os
import pandas as pd
from prefect import flow, task, get_run_logger
from datetime import datetime
from typing import Literal
from src.utils import file_dl, upload_to_s3
from upsetplot import UpSet, from_indicators
import matplotlib.pyplot as plt

@task(log_prints=True, name="Generate IDC Link Out")
def generate_idc_link_out(sample_df_path, manifest_path):
    """Generate a sample data resource file for IDC pathology slide links.

    Args:
        sample_df_path (str): path to the sample data file
        manifest_path (str): path to the manifest file

    Returns:
        str: name of sample data resource file generated
    """
    logger = get_run_logger()

    logger.info("Generating IDC link out file")
    
    # read in sample data file
    sample_df = pd.read_csv(sample_df_path, sep="\t", header=4)[['PATIENT_ID', 'SAMPLE_ID']]
    
    # add col of RESOURCE_ID set to IDC
    sample_df['RESOURCE_ID'] = 'PATHOLOGY_SLIDE'

    # read in pathology image manifest file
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

@task(log_prints=True, name="Generate Upset Plot for OpenPedCan Analysis")
def upset_plot(open_ped_can_manifest_df, merged_df, variable):
    """Function to plot upset plots for overlaps between CCDI and OpenPedCan Data across a specified variable

    Args:
        open_ped_can_manifest_df (pd.DataFrame): OpenPedCan manifest dataframe
        merged_df (pd.DataFrame): Merged dataframe containing CCDI data
        variable (str): Column name to analyze overlaps across
    
    Returns:
        str: filename of the generated upset plot image
    """

    logger = get_run_logger()

    logger.info("Generating upset plots for OpenPedCan analysis")
    
    # create merged df
    patient_clin_parse_merge_kf_ids = open_ped_can_manifest_df.merge(merged_df)

    # Create a binary matrix of participant vs study
    membership = pd.crosstab(patient_clin_parse_merge_kf_ids['Kids_First_Participant_ID'], patient_clin_parse_merge_kf_ids[variable])

    # Make sure values are boolean (True = participant in that study)
    membership = membership.astype(bool)

    # Convert to proper format for UpSet
    upset_data = from_indicators(membership, data=None)

    #Create UpSet plot from the binary DataFrame
    upset = UpSet(upset_data, subset_size='count', show_counts=True)
    plt.figure(figsize=(10,6))
    upset.plot()
    plt.suptitle(f'CCDI-Matched Participant Overlap Across {variable}')
    plt_filename = f"ccdi_participant_upset_plot_{variable}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.png"
    plt.savefig(plt_filename)
    return plt_filename

@task(log_prints=True, name="Generate C3DC Link Out")
def generate_c3dc_link_out(patient_clinical_file_path, manifest_path):
    """Generate a patient data resource file for C3DC patient links.

    Args:
        patient_clinical_file_path (str): path to the patient clinical file
        manifest_path (str): path to the manifest file

    Returns:
        str: name of patient data resource file generated
    """

    logger = get_run_logger()

    logger.info("Generating C3DC link out file")

    # read in patient clinical file
    patient_clinical_df = pd.read_csv(patient_clinical_file_path, sep="\t", header=4)[['PATIENT_ID']]

    # read in participant manifest file
    patient_manifest_df = pd.read_excel(manifest_path, sheet_name="participant")

    # filter down patient_clinical_df to only include patients present in the manifest
    filtered_patient_clinical_df = patient_clinical_df[patient_clinical_df['PATIENT_ID'].isin(patient_manifest_df['participant_id'])]
    logger.info(f"Number of patients indexed in C3DC after filtering with manifest by participant_id: {filtered_patient_clinical_df.shape[0]}")

    # specify RESOURCE_ID for the filtered patients
    filtered_patient_clinical_df['RESOURCE_ID'] = "C3DC_PT_LINK"

    # generate URL by appending patient ID to a base URL
    base_url = "https://clinicalcommons.ccdi.cancer.gov/exploreParticipants?p_id="
    filtered_patient_clinical_df['URL'] = filtered_patient_clinical_df['PATIENT_ID'].apply(lambda x: base_url + x)

    # set output file name for the patient link out data
    output_file = f"data_resource_patient_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"

    # write the filtered patient clinical data to the output file
    filtered_patient_clinical_df.to_csv(output_file, sep="\t", index=False)
    return output_file

@task(log_prints=True, name="Generate C3DC Link Out for OpenPedCan")
def generate_open_ped_can_link_out(open_ped_can_manifest_path, patient_clinical_file_path, c3dc_participants_list):
    """Generate a patient data resource file for C3DC patient links for OpenPedCan dataset.

    Args:
        open_ped_can_manifest_path (str): path to the OpenPedCan manifest file
        patient_clinical_file_path (str): path to the patient clinical file
        c3dc_participants_list (list): A CSV file that contains 2 cols: CCDI Study ID and Participant ID

    Returns:
        str: name of patient data resource file generated
    """
    
    logger = get_run_logger()
    
    logger.info("Generating C3DC link out file for OpenPedCan participants")

    # collection list for output files
    output_files = []

    # read in C3DC participants list file
    c3dc_participants_df = pd.read_csv(c3dc_participants_list)
    c3dc_participants_df.columns = ['Study ID', 'Participant ID']

    # read in patient clinical file
    patient_clinical_df = pd.read_csv(patient_clinical_file_path, sep="\t", header=4)

    # read in OpenPedCan manifest file
    open_ped_can_manifest_df = pd.read_excel(open_ped_can_manifest_path, sheet_name="histologies_file")
    open_ped_can_manifest_df = open_ped_can_manifest_df[['cohort', 'sub_cohort', 'Kids_First_Participant_ID', 'cohort_participant_id']]

    logger.info("OpenPedCan manifest file read successfully. Transforming file for analysis.")

    # transformation: melt cols in open_ped_can_manifest_df to distinguish ID types
    open_ped_can_manifest_df_melt = pd.melt(open_ped_can_manifest_df, id_vars=['cohort', 'sub_cohort'], var_name='id_type', value_name='Participant ID')

    # drop NAs from melt and drop duplicates
    open_ped_can_manifest_df_melt = open_ped_can_manifest_df_melt.dropna(subset=['Participant ID']).drop_duplicates()

    logger.info("OpenPedCan manifest file transformed successfully.")
    logger.info("Finding matches against C3DC participants list.")

    # need to checks for matches against the 2 different ID types from paper supp file (i.e. OpenPedCan Manifest file)
    # merge to find all ID hits against C3DC participants list
    id_hits = open_ped_can_manifest_df_melt.merge(c3dc_participants_df, on='Participant ID', how='inner')
    
    # check 1: match against 'Kids_First_Participant_ID'
    kf_id_hits = id_hits[id_hits['id_type'] == 'Kids_First_Participant_ID']

    # set Kids_First_Participant_ID == Participant ID for kf_id_hits
    kf_id_hits['Kids_First_Participant_ID'] = kf_id_hits['Participant ID']
    
    # check 2: match against 'cohort_participant_id' and remove dupes that were already found from 'Kids_First_Participant_ID' hits
    cohort_id_hits = id_hits[id_hits['id_type'] == 'cohort_participant_id']
    cohort_id_hits = cohort_id_hits[~cohort_id_hits['Participant ID'].isin(kf_id_hits['Participant ID'])]

    # convert the cohort_id_hits to their associated Kids_First_Participant_IDs
    cohort_id_hits_kf = open_ped_can_manifest_df[open_ped_can_manifest_df['cohort_participant_id'].isin(cohort_id_hits['Participant ID'])][['Kids_First_Participant_ID', 'cohort_participant_id']].drop_duplicates()
    cohort_id_hits_kf.columns = ['Kids_First_Participant_ID', 'Participant ID']

    # merge back to c3dc_participants_df to get the final list of hits
    cohort_id_hits_final = cohort_id_hits_kf.merge(c3dc_participants_df, on='Participant ID', how='inner').drop_duplicates()

    # combine the Kids_First_Participant_ID hits and the cohort_id_hits_final to get all unique hits
    all_hits = pd.concat([kf_id_hits, cohort_id_hits_final], ignore_index=True).drop(columns=['id_type', 'cohort', 'sub_cohort'], errors='ignore').drop_duplicates()
    
    # find patients in OpenPedCan patient_clinical_df that have hits in all_hits
    patient_hits = patient_clinical_df[patient_clinical_df['PATIENT_ID'].isin(all_hits['Kids_First_Participant_ID'])][['PATIENT_ID', 'EXTERNAL_PATIENT_ID']]
    patient_hits.columns = ['Kids_First_Participant_ID', 'EXTERNAL_PATIENT_ID']

    logger.info("Patient hits in OpenPedCan-CDI identified successfully.")
    logger.info(f"TOTAL UNIQ OPENPEDCAN PATIENT HITS: {len(patient_hits)}")

    # create merged df that combines all_hits with patient_hits to get the final mapping
    merged_df = all_hits.merge(patient_hits, on='Kids_First_Participant_ID', how='inner')[['Kids_First_Participant_ID', 'Participant ID', 'Study ID']].drop_duplicates()

    logger.info(f"TOTAL UNIQ CCDI PATIENT HITS: {len(merged_df)}")

    merged_df_file = f"OpenPedCan_CCDI_hits_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    merged_df.to_csv(merged_df_file, index=False)
    logger.info(f"Merged DataFrame saved to {merged_df_file}")

    # create summary counts file that does counts by Study ID
    summary_counts = merged_df.groupby('Study ID').size().reset_index(name='COUNT').sort_values(by='COUNT', ascending=False)
    summary_counts_file = f"summary_counts_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    summary_counts.to_csv(summary_counts_file, index=False)
    logger.info(f"Summary counts saved to {summary_counts_file}")

    # make a copy of merged_df for resource file
    resource_df = merged_df.copy()

    # set resrouce type
    resource_df['RESOURCE_ID'] = "C3DC_PT_LINK"

    # generate URL by appending patient ID to a base URL
    base_url = "https://clinicalcommons.ccdi.cancer.gov/exploreParticipants?p_id="
    resource_df['URL'] = resource_df['Participant ID'].apply(lambda x: base_url + x)

    # drop the 'Participant ID' and 'Study ID' columns for the resource file
    resource_df = resource_df.drop(columns=['Participant ID', 'Study ID'])

    # drop duplicate rows for the resource file
    resource_df = resource_df.drop_duplicates()

    # rename columns for resource file
    resource_df.columns = ['PATIENT_ID', 'RESOURCE_ID', 'URL']

    # save resource file
    resource_file = f"data_resource_patient_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
    resource_df.to_csv(resource_file, sep="\t", index=False)
    logger.info(f"Resource DataFrame saved to {resource_file}")

    # perform upset plots for following variables using upset_plot() function
    variables_to_plot = ['cohort', 'sub_cohort', 'Study ID']
    for variable in variables_to_plot:
        plt_filename = upset_plot(open_ped_can_manifest_df, merged_df, variable)
        output_files.append(plt_filename)

    return [merged_df_file, summary_counts_file, resource_file] + output_files
    
DropDownChoices = Literal["C3DC", "IDC", "OpenPedCan"]

@flow(name="CBio Link Outs", log_prints=True)
def cbio_link_out(link_out_type: DropDownChoices, bucket: str, runner: str, sample_clinical_file_path: str=None, patient_clinical_file_path: str=None, manifest_path: str=None, openpedcan_manifest_path: str=None, c3dc_participants_list: str=None):
    """Generates link out files for different data sources based on the choice.

    Args:
        link_out_type (DropDownChoices): The external data source choice for generating link out files.
        bucket (str): The S3 bucket to upload the generated link out files to.
        runner (str): The destination directory in bucket for output files.
        sample_clinical_file_path (str, optional): Path to data_clinical_sample file. Defaults to None.
        patient_clinical_file_path (str, optional): Path to data_clinical_patient file. Defaults to None.
        manifest_path (str, optional): Path to the CCDI DCC manifest XLSX file. Defaults to None.
        openpedcan_manifest_path (str, optional): Path to the OpenPedCan reference file. Defaults to None.
        c3dc_participants_list (str, optional): Path to the C3DC participants list file. Defaults to None.
    """

    logger = get_run_logger()

    # for each choice, check that correspoinding inputs were provided
    if link_out_type == "C3DC":
        if not patient_clinical_file_path:
            raise ValueError("patient_clinical_file_path is required for C3DC choice")
        if not manifest_path:
            raise ValueError("manifest_path is required for C3DC choice")
    elif link_out_type == "IDC":
        if not sample_clinical_file_path:
            raise ValueError("sample_clinical_file_path is required for IDC choice")
        if not manifest_path:
            raise ValueError("manifest_path is required for IDC choice")
    elif link_out_type == "OpenPedCan":
        if not openpedcan_manifest_path:
            raise ValueError("openpedcan_manifest_path is required for OpenPedCan choice")
        if not c3dc_participants_list:
            raise ValueError("c3dc_participants_list is required for OpenPedCan choice")
        if not patient_clinical_file_path:
                    raise ValueError("patient_clinical_file_path is required for OpenPedCan choice")
    else:
        raise ValueError(f"Invalid choice: {link_out_type}")

    logger.info(f"Generating link out files for choice: {link_out_type}")

    if link_out_type == "C3DC":

        logger.info("Downloading input files for C3DC choice")

        # download input files
        file_dl(bucket, patient_clinical_file_path)
        file_dl(bucket, manifest_path)

        # base file paths for input files
        patient_clinical_file_path = os.path.basename(patient_clinical_file_path)
        manifest_path = os.path.basename(manifest_path)
    
        op_file = generate_c3dc_link_out(patient_clinical_file_path, manifest_path)
        logger.info(f"Generated C3DC link out file: {op_file}")

    elif link_out_type == "IDC":

        logger.info("Downloading input files for IDC choice")

        # download input files
        file_dl(bucket, sample_clinical_file_path)
        file_dl(bucket, manifest_path)

        # base file paths for input files
        sample_clinical_file_path = os.path.basename(sample_clinical_file_path)
        manifest_path = os.path.basename(manifest_path)

        op_file = generate_idc_link_out(sample_clinical_file_path, manifest_path)
        logger.info(f"Generated IDC link out file: {op_file}")

    elif link_out_type == "OpenPedCan":

        logger.info("Downloading input files for OpenPedCan choice")

        # download input files
        file_dl(bucket, openpedcan_manifest_path)
        file_dl(bucket, c3dc_participants_list)
        file_dl(bucket, patient_clinical_file_path)

        # base file paths for input files
        openpedcan_manifest_path = os.path.basename(openpedcan_manifest_path)
        c3dc_participants_list = os.path.basename(c3dc_participants_list)
        patient_clinical_file_path = os.path.basename(patient_clinical_file_path)

        output_files = generate_open_ped_can_link_out(openpedcan_manifest_path, patient_clinical_file_path, c3dc_participants_list)
        merged_df_file, summary_counts_file, resource_file = output_files[:3]
        logger.info(f"Generated OpenPedCan link out files: {merged_df_file}, {summary_counts_file}, {resource_file}, and upset plots: {output_files[3:]}")

    else:
        raise ValueError(f"Invalid choice: {link_out_type}")

    # upload the generated link out file
    if link_out_type == "OpenPedCan":
        for data_file in output_files:
            upload_to_s3(
                data_file,
                bucket,
                runner,
            )
    else:
        upload_to_s3(
            op_file,
            bucket,
            runner,
        )
    