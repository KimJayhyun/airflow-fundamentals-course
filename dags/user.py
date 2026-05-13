import requests
from airflow.sdk import Asset, Context, asset


@asset(schedule="@daily", uri="https://jsonplaceholder.typicode.com/users")
def user(self) -> list[dict[str, str]]:
    response = requests.get(self.uri)
    response.raise_for_status()

    return response.json()


@asset.multi(
    schedule=user,
    outlets=[
        Asset(name="user_location"),
        Asset(name="user_login"),
    ],
)
def user_info(user: Asset, context: Context) -> list[dict[str, str]]:
    # airflow 2.5.x 버전에서는 context["ti"]가 존재하지 않음
    # user_data = context["ti"].xcom_pull(dag_id=user.name, task_ids=user.name)
    user_data = context["inlet_events"][user][-1].source_task_instance.xcom_pull()

    return [
        [
            {
                "name": user["name"],
                "username": user["username"],
                "email": user["email"],
                "website": user["website"],
            }
            for user in user_data
        ],
        [
            {
                "name": user["name"],
                "city": user["address"]["city"],
                "zipcode": user["address"]["zipcode"],  # country 없음, zipcode로 대체
            }
            for user in user_data
        ],
    ]


# @asset(schedule=user)
# def user_location(user: Asset, context: Context) -> list[dict[str, str]]:
#     # airflow 2.5.x 버전에서는 context["ti"]가 존재하지 않음
#     # user_data = context["ti"].xcom_pull(dag_id=user.name, task_ids=user.name)
#     user_data = context["inlet_events"][user][-1].source_task_instance.xcom_pull()

#     return [
#         {
#             "name": user["name"],
#             "city": user["address"]["city"],
#             "zipcode": user["address"]["zipcode"],  # country 없음, zipcode로 대체
#         }
#         for user in user_data
#     ]


# @asset(schedule=user)
# def user_login(user: Asset, context: Context) -> list[dict[str, str]]:
#     # airflow 2.5.x 버전에서는 context["ti"]가 존재하지 않음
#     # user_data = context["ti"].xcom_pull(dag_id=user.name, task_ids=user.name)
#     user_data = context["inlet_events"][user][-1].source_task_instance.xcom_pull()

#     return [
#         {
#             "name": user["name"],
#             "username": user["username"],
#             "email": user["email"],
#             "website": user["website"],
#         }
#         for user in user_data
#     ]
