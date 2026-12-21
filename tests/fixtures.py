"""Tiny source files with the real H&M headers and the quirks found when profiling the real data."""

from pathlib import Path

ARTICLES = (
    "article_id,product_code,prod_name,product_type_no,product_type_name,product_group_name,graphical_appearance_no,"
    "graphical_appearance_name,colour_group_code,colour_group_name,perceived_colour_value_id,perceived_colour_value_name,"
    "perceived_colour_master_id,perceived_colour_master_name,department_no,department_name,index_code,index_name,"
    "index_group_no,index_group_name,section_no,section_name,garment_group_no,garment_group_name,detail_desc\n"
    '0108775015,0108775,Strap top,253,Vest top,Garment Upper body,1010016,Solid,09,Black,4,Dark,5,Black,1676,'
    'Jersey Basic,A,Ladieswear,1,Ladieswear,16,Womens Everyday Basics,1002,Jersey Basic,"Jersey top with narrow '
    'shoulder straps."\n'
    "0110065001,0110065,OP T-shirt (Idro),306,Bra,Underwear,1010016,Solid,09,Black,4,Dark,5,Black,1339,"
    "Clean Lingerie,B,Lingeries/Tights,1,Ladieswear,61,Womens Lingerie,1017,\"Under-, Nightwear\",\n"
)

# Placeholder postcode shared by 8.8 % of real customers; missing flags mean "no".
PLACEHOLDER = "2c29ae653a9282cce4151bd87643c907644e09541abc28ae87dea0d1f6603b1c"
CUSTOMERS = (
    "customer_id,FN,Active,club_member_status,fashion_news_frequency,age,postal_code\n"
    f"{'a' * 64},,,ACTIVE,NONE,49,{'b' * 64}\n"
    f"{'c' * 64},1.0,1.0,ACTIVE,Regularly,25,{PLACEHOLDER}\n"
    f"{'d' * 64},,,,,,{'e' * 64}\n"
)

TRANSACTIONS = (
    "t_dat,customer_id,article_id,price,sales_channel_id\n"
    f"2018-09-20,{'a' * 64},0108775015,0.0508474576271186,2\n"
    f"2018-09-20,{'a' * 64},0108775015,0.0508474576271186,2\n"  # repeated line: a second unit
    f"2018-10-02,{'c' * 64},0110065001,0.0304915254237288,1\n"
    f"2018-11-15,{'d' * 64},0108775015,0.0491525423728813,2\n"
)


def write_raw(directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "articles.csv").write_text(ARTICLES)
    (directory / "customers.csv").write_text(CUSTOMERS)
    (directory / "transactions_train.csv").write_text(TRANSACTIONS)
    return directory
