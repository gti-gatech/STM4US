"""
Main script driver that check GT data sync daily on the
S3 bucket legacy-pmd-bucket (legacy bucket) for prod env.

If running in dev or stage, no check is made and Arcadis data deletion
will be executed on the upload-bucket or upload-bucket, respectively.

"""

import os
import boto3
from pytz import timezone
from datetime import datetime


class CheckGTSyncArcadis:

    def __init__(self, PARAMS: dict) -> None:

        self.date_format_with_dash = PARAMS["DATE_FORMAT_WITH_DASH"]
        self.timezone = PARAMS["TIMEZONE"]
        self.s3_bucket = PARAMS["ARCADIS_PMD_BUCKET"]
        self.s3_folder = PARAMS["ARCADIS_PMD_FOLDER"]
        self.gt_data_sync_file = PARAMS["GT_DATA_SYNC_FILE"]

        # initialize s3 client
        self.s3_client = boto3.client("s3")


    def find_today_date(self) -> str:

        # find today's date and convert it to a string
        eastern = timezone(self.timezone)
        now = datetime.now(eastern) # datetime object
        today = now.strftime(self.date_format_with_dash)

        print("Today's date:", today)

        return today
    

    def check_data_sync_arcadis(self) -> str:

        # check data sync on GT campus - prod only
        gt_data_sync_filepath = os.path.join(self.s3_folder, self.gt_data_sync_file)
        sync_response = self.s3_client.get_object(
            Bucket = self.s3_bucket,
            Key = gt_data_sync_filepath,
        )

        sync_date = sync_response["Body"].read().decode("utf-8")
        sync_date = sync_date.split(" ")[0] # extract the date portion only

        print("The GT data sync date:", sync_date)

        return sync_date
    
