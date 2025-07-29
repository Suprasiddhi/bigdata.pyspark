import os, sys, requests
from zipfile import ZipFile

def download_zip_file(url,output_dir):
    response=requests.get(url,stream=True)
    os.makedirs(output_dir,exist_ok=True)
    if response.status_code==200:
        filename=os.path.join(output_dir, "downloaded.zip")
        with open(filename, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)
        print(f"Download zip file : {filename}")
        return filename
    else:
        raise Exception(f"Failed to download file: Status code {response.status_code}")
    
def extract_zip_file(zip_filename, output_dir):

    with ZipFile(zip_filename, "r") as zip_file:
        zip_file.extractall(output_dir)
    
    print(f"Extracted files written to: {output_dir}")
    print("Removing the zip file")
    os.remove(zip_filename)

def fix_json_dict(output_dir):
    import json
    file_path=os.path.join(output_dir,"dict_artists.json")
    with open(file_path,"r") as f:
        data=json.load(f)
    
    with open(os.path.join(output_dir,"fixed_da.json"), "w", encoding="utf-8") as f_out:
        for key, value in data.items():
            record={"id":key, "related_ids":value}
            json.dump(record,f_out, ensure_ascii=False)
            f_out.write("\n")
        print(f"File {file_path} has been fixed and written to {output_dir} as fixed_da.json")
    print("Removing the original file")
    os.remove(file_path)

if __name__=="__main__":
    if len(sys.argv)<2:
        print("Extraction path is required")
        print("Exame Usage:")
        print("python3 execute.py /home/supra/Workspace/elt/extract")
    else:
        try:
            print("Starting Extraction Engine...")
            EXTRACT_PATH=sys.argv[1]
            KAGGLE_URL="https://storage.googleapis.com/kaggle-data-sets/1833/3172/bundle/archive.zip?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=gcp-kaggle-com%40kaggle-161607.iam.gserviceaccount.com%2F20250804%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20250804T063404Z&X-Goog-Expires=259200&X-Goog-SignedHeaders=host&X-Goog-Signature=37ee913e1bea079c93cb52ede861669c0673802d26ff5c84feeb8ed0c2618c8ab7c36dee34e72ba28163b4a10a31fb0436d5d89436e05f82d69a2120fc4e1b8a43f3076592db7511cd1f2bad69c07c6c2949df7fb9217bb4bb5d8edac194e35e4f794428395d3474fcb22e51174bbb6a7c6201911763bf5ad5b289002cc9d185c5ced92947da6c96a64769fa237e071ee7d6e498ed81ad0fbffbe7f94ed66e491c3aaa9607f0192e0d216a59b43a25ff0da914c8b5cfc313b0cb16a133133ba2c55ec0c8c019dda69e7883e18c97a37cb05bdca524e5733d766ab0bcb786effd31025ba05d7e1c9fc56a29e4167019cd1d308321f8fff31008816c27c3a68d9f"
            zip_filename=download_zip_file(KAGGLE_URL, EXTRACT_PATH)
            extract_zip_file(zip_filename, EXTRACT_PATH)
            fix_json_dict(EXTRACT_PATH)
            print("Extraction Sucessfully Complete!!!")
        except Exception as e:
            print(f"Error: {e}")