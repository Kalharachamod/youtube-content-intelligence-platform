import os
from googleapiclient.discovery import build
from sqlalchemy import create_engine, text

# =========================================================================
# 🌍 NEON.TECH CLOUD DATABASE CONNECTION
# =========================================================================
DATABASE_URL = "postgresql://neondb_owner:npg_xImuo4UrVJ0R@ep-withered-firefly-aovryl14.c-2.ap-southeast-1.aws.neon.tech/neondb?sslmode=require"

YOUTUBE_API_KEY = "AIzaSyCPxmSs1ffqj-7rz9Ne3fVeeWTSnYsVAr8"

# API සහ Neon Cloud Database Engine එක පණ ගැන්වීම
youtube = build('youtube', 'v3', developerKey=YOUTUBE_API_KEY)
db_engine = create_engine(DATABASE_URL)

def create_tables_if_not_exists():
    """Cloud Database එකක් නිසා මුලින්ම වගු (Tables) ටික ස්වයංක්‍රීයව සාදාගැනීම."""
    print("🛠️ Checking and creating tables in Neon Cloud Database...")
    with db_engine.begin() as connection:
        # 1. videos Table
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS videos (
                video_id VARCHAR(50) PRIMARY KEY,
                channel_id VARCHAR(50),
                title TEXT,
                description TEXT,
                tags TEXT[],
                published_at TIMESTAMP,
                thumbnail_url TEXT,
                user_search_query TEXT
            );
        """))
        
        # 2. video_stats_history Table (UTC TIMESTAMP VERSION)
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS video_stats_history (
                video_id VARCHAR(50),
                fetch_timestamp TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                view_count BIGINT,
                like_count BIGINT,
                comment_count BIGINT,
                PRIMARY KEY (video_id, fetch_timestamp)
            );
        """))
        
        # 3. comments Table
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS comments (
                comment_id VARCHAR(50) PRIMARY KEY,
                video_id VARCHAR(50),
                comment_text TEXT,
                like_count INT,
                published_at TIMESTAMP,
                user_search_query TEXT
            );
        """))
    print("✅ Tables are ready!")

def run_data_ingestion_pipeline(search_query, max_videos=30):
    """
    වැඩිම Views තියෙන වීඩියෝ සහ ඒවායේ කමෙන්ට්ස් ලබාගෙන 
    Neon Cloud PostgreSQL ගත කරන ප්‍රධාන පයිප්ලයින් එක.
    """
    print(f"🚀 [START] Data Ingestion Pipeline for Query: '{search_query}'")
    
    # 1. YouTube API - වැඩිම Views තියෙන වීඩියෝ විතරක් සෙවීම
    try:
        search_response = youtube.search().list(
            q=search_query,
            type='video',
            part='id,snippet',
            order='viewCount',       # 👈 ⚠️ වැඩිම Views තියෙන ඒවා පිළිවෙළට ගන්නා කොන්දේසිය
            maxResults=max_videos
        ).execute()
    except Exception as e:
        print(f"❌ YouTube API Error: {e}")
        return
        
    video_ids = [item['id']['videoId'] for item in search_response.get('items', [])]
    if not video_ids:
        print("⚠️ No videos found.")
        return

    # 2. YouTube API - වීඩියෝ වල සංඛ්‍යාලේඛන (Stats) ගැනීම
    video_response = youtube.videos().list(id=','.join(video_ids), part='id,snippet,statistics').execute()
    
    print("💾 Connecting to Neon Cloud PostgreSQL and inserting data...")
    with db_engine.begin() as connection:
        for item in video_response.get('items', []):
            v_id = item['id']
            snippet = item['snippet']
            stats = item.get('statistics', {})
            published_at = snippet['publishedAt'].replace('Z', '')
            
            # 1. videos වගුවට දත්ත දැමීම
            connection.execute(text("""
                INSERT INTO videos (video_id, channel_id, title, description, tags, published_at, thumbnail_url, user_search_query)
                VALUES (:v_id, :channel_id, :title, :desc, :tags, :published_at, :thumb_url, :user_search_query)
                ON CONFLICT (video_id) DO NOTHING;
            """), {'v_id': v_id, 'channel_id': snippet['channelId'], 'title': snippet['title'], 'desc': snippet['description'], 'tags': snippet.get('tags', []), 'published_at': published_at, 'thumb_url': snippet['thumbnails']['high']['url'], 'user_search_query': search_query})
            
            # 2. video_stats_history වගුවට දත්ත දැමීම (UTC Timestamp අනුව නිවැරදිව සකස් කර ඇත)
            connection.execute(text("""
                INSERT INTO video_stats_history (video_id, view_count, like_count, comment_count)
                VALUES (:v_id, :views, :likes, :comments)
                ON CONFLICT (video_id, fetch_timestamp) DO NOTHING;
            """), {'v_id': v_id, 'views': int(stats.get('viewCount', 0)), 'likes': int(stats.get('likeCount', 0)), 'comments': int(stats.get('commentCount', 0))})
            
            # 3. comments වගුවට දත්ත දැමීම
            try:
                comment_response = youtube.commentThreads().list(videoId=v_id, part='id,snippet', maxResults=20, textFormat='plainText').execute()
                for c_item in comment_response.get('items', []):
                    top_comment = c_item['snippet']['topLevelComment']
                    connection.execute(text("""
                        INSERT INTO comments (comment_id, video_id, comment_text, like_count, published_at, user_search_query)
                        VALUES (:c_id, :v_id, :text, :like_count, :published_at, :user_search_query)
                        ON CONFLICT (comment_id) DO NOTHING;
                    """), {'c_id': top_comment['id'], 'v_id': v_id, 'text': top_comment['snippet']['textDisplay'], 'like_count': top_comment['snippet']['likeCount'], 'published_at': top_comment['snippet']['publishedAt'].replace('Z', ''), 'user_search_query': search_query})
            except Exception:
                pass

    print(f"✅ [SUCCESS] Ingestion Completed for '{search_query}'. Data is now safe in Neon Cloud!")

if __name__ == "__main__":
    # මුලින්ම Cloud DB එක ඇතුළේ වගු ටික සකස් කර ගැනීම
    create_tables_if_not_exists()
    print("--------------------------------------------------")

    # 🔬 රිසර්ච් එකේ Initial Development එකට තෝරාගත්තු ප්‍රධාන ප්‍රභේද 4
    research_categories = [
        'village cooking sri lanka',     # Food Niche
        'gaming walkthrough',            # Gaming Niche
        'python programming tutorial',   # Tech/Education Niche
        'sri lanka travel vlog'          # Travel Niche
    ]
    
    print(f"📚 Total categories to process: {len(research_categories)}")
    print("--------------------------------------------------")
    
    # එකින් එක Category එක ස්වයංක්‍රීයව ක්ලවුඩ් එකට අප්ලෝඩ් වීම
    for category in research_categories:
        run_data_ingestion_pipeline(search_query=category, max_videos=30)
        print("--------------------------------------------------")
        
    print("🎉 [SUCCESS] Data collection completed for all 4 main categories in Cloud PostgreSQL!")