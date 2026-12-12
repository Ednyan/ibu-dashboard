import csv
import hashlib
import os
import time
from datetime import datetime
from pathlib import Path

import requests
import tomllib

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config.toml"


def _ordinal_suffix(day: int) -> str:
    if 11 <= day % 100 <= 13:
        return "th"
    return {1: "st", 2: "nd", 3: "rd"}.get(day % 10, "th")


def _format_run_timestamp(dt: datetime | None = None) -> str:
    now = (dt or datetime.now()).astimezone()
    month = now.strftime("%b")
    day = now.day
    year = now.year
    hour = now.strftime("%I").lstrip("0") or "0"
    minute = now.strftime("%M")
    am_pm = now.strftime("%p")
    tz = now.strftime("%Z") or "LOCAL"
    return f"{month} {day}{_ordinal_suffix(day)}, {year} {hour}:{minute}{am_pm} {tz}"


def _coerce_bool(value, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def _resolve_config_path(config_path: str | None) -> Path:
    if config_path:
        candidate = Path(config_path)
    else:
        candidate = DEFAULT_CONFIG_PATH

    if candidate.is_absolute():
        return candidate

    cwd_candidate = Path.cwd() / candidate
    if cwd_candidate.exists():
        return cwd_candidate

    return PROJECT_ROOT / candidate


def _load_scraper_config(config_path: str | None = None) -> tuple[dict, Path]:
    path = _resolve_config_path(config_path)
    defaults = {
        "scraper": {
            "general": {
                "request_timeout_seconds": 60,
                "teams_rank_limit": 150,
            },
            "sheepit": {
                "username": "your_username_here",
                "password": "your_password_here",
                "api_url": "https://api.sheepit-renderfarm.com",
                "team_url": "https://www.sheepit-renderfarm.com/team/2109",
            },
            "output": {
                "team_info_folder": "Scraped_Team_Info",
                "teams_points_folder": "Scraped_Teams_Points",
            },
            "dashboard": {
                "team_probation_url": "",
                "trigger_notifications": True,
            },
        },
    }
    raw = {}

    if path.exists():
        try:
            with open(path, "rb") as f:
                raw = tomllib.load(f)
        except Exception as e:
            print(f"Error: Failed to parse config at {path}: {e}")
            raise RuntimeError(f"Invalid TOML in {path}: {e}") from e
    else:
        print(f"Warning: Config file not found at {path}. Using built-in defaults.")
        print("Warning: Copy config.toml.example to config.toml and set real values.")

    scraper_root = raw.get("scraper", {})
    general_cfg = scraper_root.get("general", {})
    sheepit_cfg = scraper_root.get("sheepit", {})
    output_cfg = scraper_root.get("output", {})
    dashboard_cfg = scraper_root.get("dashboard", {})

    config = {
        "sheepit": {
            "username": sheepit_cfg.get(
                "username", defaults["scraper"]["sheepit"]["username"]
            ),
            "password": sheepit_cfg.get(
                "password", defaults["scraper"]["sheepit"]["password"]
            ),
            "api_url": sheepit_cfg.get(
                "api_url", defaults["scraper"]["sheepit"]["api_url"]
            ).rstrip("/"),
            "team_url": sheepit_cfg.get(
                "team_url", defaults["scraper"]["sheepit"]["team_url"]
            ),
        },
        "output": {
            "team_info_folder": output_cfg.get(
                "team_info_folder", defaults["scraper"]["output"]["team_info_folder"]
            ),
            "teams_points_folder": output_cfg.get(
                "teams_points_folder",
                defaults["scraper"]["output"]["teams_points_folder"],
            ),
        },
        "dashboard": {
            "team_probation_url": dashboard_cfg.get(
                "team_probation_url",
                defaults["scraper"]["dashboard"]["team_probation_url"],
            ),
            "trigger_notifications": _coerce_bool(
                dashboard_cfg.get(
                    "trigger_notifications",
                    defaults["scraper"]["dashboard"]["trigger_notifications"],
                ),
                default=defaults["scraper"]["dashboard"]["trigger_notifications"],
            ),
        },
        "scraper": {
            "request_timeout_seconds": int(
                general_cfg.get(
                    "request_timeout_seconds",
                    defaults["scraper"]["general"]["request_timeout_seconds"],
                )
            ),
            "teams_rank_limit": int(
                general_cfg.get(
                    "teams_rank_limit",
                    defaults["scraper"]["general"]["teams_rank_limit"],
                )
            ),
        },
    }

    return config, path


CONFIG, CONFIG_PATH = _load_scraper_config()

SCRAPED_TEAM_INFO_FOLDER = CONFIG["output"]["team_info_folder"]
SCRAPED_TEAMS_POINTS_FOLDER = CONFIG["output"]["teams_points_folder"]

TEAM_URL = CONFIG["sheepit"]["team_url"]
API_URL = CONFIG["sheepit"]["api_url"]
TEAM_PROBATION_URL = CONFIG["dashboard"]["team_probation_url"]

USERNAME = CONFIG["sheepit"]["username"]
PASSWORD = CONFIG["sheepit"]["password"]

REQUEST_TIMEOUT_SECONDS = CONFIG["scraper"]["request_timeout_seconds"]
TEAMS_RANK_LIMIT = CONFIG["scraper"]["teams_rank_limit"]
TRIGGER_NOTIFICATIONS = CONFIG["dashboard"]["trigger_notifications"]


def name_to_color(name):
    """Generate a consistent color for a team member name"""
    hash_object = hashlib.md5(name.encode())
    return "#" + hash_object.hexdigest()[:6]


def _api_session():
    """Create an authenticated session using SheepIt's current API v9 flow."""
    session = requests.Session()
    api_root = f"{API_URL}/api/v9"
    try:
        print("Signing into SheepIt API")
        csrf_response = session.get(
            f"{api_root}/session", timeout=REQUEST_TIMEOUT_SECONDS
        )
        csrf_response.raise_for_status()
        csrf_token = csrf_response.json().get("csrf_token")
        if not csrf_token:
            print("Error: SheepIt session response did not include a CSRF token.")
            session.close()
            return None

        login_response = session.post(
            f"{api_root}/session",
            json={"login": USERNAME, "password": PASSWORD},
            headers={"Accept": "application/json", "X-CSRF-Token": csrf_token},
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        if login_response.status_code not in (200, 201):
            try:
                detail = login_response.json().get("error", {}).get("message")
            except (ValueError, AttributeError):
                detail = None
            print(
                "Error: SheepIt API sign-in failed "
                f"(status {login_response.status_code})"
                + (f": {detail}" if detail else ".")
            )
            session.close()
            return None

        return session
    except (requests.RequestException, ValueError) as e:
        print(f"Error: Could not establish a SheepIt API session: {e}")
        session.close()
        return None


def _format_api_joined_date(value):
    """Convert the API's ISO join timestamp to the legacy CSV date format."""
    if not value:
        return ""
    try:
        if isinstance(value, (int, float)):
            joined = datetime.fromtimestamp(value)
        else:
            joined = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        day = joined.day
        return f"{joined.strftime('%B')} {day}{_ordinal_suffix(day)}, {joined.year}"
    except (TypeError, ValueError, OverflowError, OSError):
        return str(value)


def ensure_output_folder():
    """Create the output folder if it doesn't exist"""
    if not os.path.exists(SCRAPED_TEAM_INFO_FOLDER):
        os.makedirs(SCRAPED_TEAM_INFO_FOLDER)
    if not os.path.exists(SCRAPED_TEAMS_POINTS_FOLDER):
        os.makedirs(SCRAPED_TEAMS_POINTS_FOLDER)


def scrape_teams_points():
    """Scrape aggregate team rankings from SheepIt's v9 JSON API.
    Output structure per row: Rank, Name, 90_days, 180_days, total_points, members."""
    session = _api_session()
    if session is None:
        return None

    try:
        response = session.get(
            f"{API_URL}/api/v9/teams", timeout=REQUEST_TIMEOUT_SECONDS
        )
        response.raise_for_status()
        payload = response.json()
        teams = payload.get("items", []) if isinstance(payload, dict) else payload
        if not isinstance(teams, list):
            print("Error: SheepIt teams API returned an unexpected response.")
            return None

        extracted = []
        for team in sorted(teams, key=lambda item: int(item.get("rank") or 0)):
            rank = int(team.get("rank") or 0)
            if not rank:
                continue
            if rank > TEAMS_RANK_LIMIT:
                break
            extracted.append(
                {
                    "rank": rank,
                    "name": team.get("name", ""),
                    "90_days": int(team.get("points_90_days") or 0),
                    "180_days": int(team.get("points_180_days") or 0),
                    "total_points": int(team.get("points") or 0),
                    "members": int(team.get("members") or 0),
                }
            )
        if not extracted:
            print("Error: SheepIt teams API returned no ranked teams.")
            return None
        return extracted
    except requests.RequestException as e:
        print(f"Error: Network error while fetching team rankings: {e}")
        return None
    except (ValueError, TypeError, AttributeError) as e:
        print(f"Error: Unexpected teams API response: {e}")
        return None
    finally:
        session.close()


def scrape_team_data():
    """Scrape team member points from SheepIt's v9 JSON API."""
    session = _api_session()
    if session is None:
        return None

    team_id = TEAM_URL.rstrip("/").rsplit("/", 1)[-1]
    try:
        response = session.get(
            f"{API_URL}/api/v9/teams/{team_id}",
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        payload = response.json()
        members = payload.get("members", []) if isinstance(payload, dict) else None
        if not isinstance(members, list):
            print("Error: SheepIt team API response did not contain a member list.")
            return None

        team_data = []
        for member in members:
            name = member.get("id") or member.get("name")
            if not name:
                continue
            team_data.append(
                {
                    "rank": str(member.get("rank", "")),
                    "name": name,
                    "points": int(member.get("contribution") or 0),
                    "joined_date": _format_api_joined_date(member.get("joined_at")),
                    "color": name_to_color(name),
                }
            )

        if not team_data:
            print("Error: SheepIt team API returned no team members.")
            return None
        print(f"Successfully fetched {len(team_data)} team members from SheepIt API")
        return team_data
    except requests.RequestException as e:
        print(f"Error: Network error while fetching team data: {e}")
        return None
    except (ValueError, TypeError, AttributeError) as e:
        print(f"Error: Unexpected team API response: {e}")
        return None
    finally:
        session.close()


def save_teams_points_to_csv(teams_points):
    """Save teams points ranking data to CSV in SCRAPED_TEAMS_POINTS_FOLDER.
    Columns: Date, Rank, Name, 90_days, 180_days, total_points, members"""
    if not teams_points:
        return None
    ensure_output_folder()
    now = datetime.now()
    date_str = now.strftime("%Y-%m-%d")
    filename = f"sheepit_teams_points_{date_str}.csv"
    path = os.path.join(SCRAPED_TEAMS_POINTS_FOLDER, filename)
    try:
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(
                [
                    "Date",
                    "Rank",
                    "Name",
                    "90_days",
                    "180_days",
                    "total_points",
                    "members",
                ]
            )
            for row in teams_points:
                writer.writerow(
                    [
                        date_str,
                        row["rank"],
                        row["name"],
                        row["90_days"],
                        row["180_days"],
                        row["total_points"],
                        row["members"],
                    ]
                )
        return path
    except Exception as e:
        print(f"Error: Failed to save teams rankings CSV: {e}")
        return None


def save_team_data_to_csv(team_data):
    """Save team data to CSV file in the Scraped_Team_Info folder"""
    if not team_data:
        return None

    # Ensure output folder exists
    ensure_output_folder()

    # Generate filename with current date
    now = datetime.now()
    timestamp_str = now.strftime("%Y-%m-%d")
    csv_filename = f"sheepit_team_points_{timestamp_str}.csv"
    csv_filepath = os.path.join(SCRAPED_TEAM_INFO_FOLDER, csv_filename)

    try:
        with open(csv_filepath, "w", newline="", encoding="utf-8") as csvfile:
            # Use the full format that matches existing files for probation tracking
            writer = csv.writer(csvfile)
            writer.writerow(["Date", "Rank", "Member", "Points", "Joined Date"])

            for entry in team_data:
                writer.writerow(
                    [
                        timestamp_str,  # Date
                        entry["rank"],  # Rank
                        entry["name"],  # Member
                        entry["points"],  # Points
                        entry["joined_date"],  # Joined Date
                    ]
                )

        return csv_filepath

    except Exception as e:
        print(f"Error: Failed to save team CSV: {e}")
        return None


def trigger_notifications():
    """Trigger notification processing by calling the probation data endpoint"""
    if not TEAM_PROBATION_URL:
        print("Warning: team_probation_url is not configured in config.toml")
        return False

    try:
        response = requests.get(TEAM_PROBATION_URL, timeout=REQUEST_TIMEOUT_SECONDS)

        if response.status_code == 200:
            return True
        else:
            print(
                f"Warning: Notification endpoint responded with status {response.status_code}"
            )
            return False

    except requests.RequestException as e:
        print(f"Error: Failed to trigger notifications: {e}")
        return False
    except Exception as e:
        print(f"Error: Unexpected error while triggering notifications: {e}")
        return False


def main():
    """Main function to run the scraper"""
    print(_format_run_timestamp())
    print("=" * 50)

    # Check credentials
    if USERNAME == "your_username_here" or PASSWORD == "your_password_here":
        print("Error: Missing SheepIt credentials in config.toml")
        print("=" * 50)
        return

    # Scrape team member points page
    team_data = scrape_team_data()
    if team_data:
        members_csv_path = save_team_data_to_csv(team_data)
    else:
        members_csv_path = None

    # Scrape teams rankings page
    teams_points = scrape_teams_points()
    if teams_points:
        rankings_csv_path = save_teams_points_to_csv(teams_points)
    else:
        rankings_csv_path = None

    success_any = bool(members_csv_path or rankings_csv_path)
    if success_any:
        # Slight delay then trigger dashboard refresh (only once)
        if TRIGGER_NOTIFICATIONS:
            time.sleep(2)
            trigger_notifications()
    else:
        print("Error: No data scraped successfully")

    print("=" * 50)


if __name__ == "__main__":
    main()
