import os
from googleapiclient.discovery import build
from sqlalchemy import create_engine, text

# =========================================================================
# 🌍 NEON.TECH CLOUD DATABASE CONNECTION (UTC TIMESTAMP VERSION)
# =========================================================================
DATABASE_URL = "postgresql://neondb_owner:npg_xImuo4UrVJ0R@ep-withered-firefly-aovryl14.c-2.ap-southeast-1.aws.neon.tech/neondb?sslmode=require"

YOUTUBE_API_KEY = "AIzaSyCPxmSs1ffqj-7rz9Ne3fVeeWTSnYsVAr8"

# API සහ Cloud Database Engine එක පණ ගැන්වීම
youtube = build('youtube', 'v3', developerKey=YOUTUBE_API_KEY)
db_engine = create_engine(DATABASE_URL)

def run_daily_stats_updater():
    print("🔄 [START] Daily Stats Updater Ingestion Pipeline (UTC Time-Series)...")
    
    # 1. Cloud DB එකේ දැනට තියෙන ඔක්කොම Video IDs ටික ඇදලා ගැනීම
    try:
        with db_engine.connect() as connection:
            result = connection.execute(text("SELECT video_id FROM videos;"))
            video_ids = [row[0] for row in result.fetchall()]
    except Exception as e:
        print(f"❌ Database Read Error: {e}")
        return

    if not video_ids:
        print("⚠️ No videos found in the database to update.")
        return
        
    print(f"📊 Found {len(video_ids)} videos to update. Fetching latest stats from YouTube API...")

    # 2. YouTube API එකෙන් වීඩියෝ 50 බැගින් කොටස් කරලා (Batches) අලුත් Stats ගැනීම
    updated_count = 0
    for i in range(0, len(video_ids), 50):
        batch_ids = video_ids[i:i+50]
        
        try:
            video_response = youtube.videos().list(
                id=','.join(batch_ids),
                part='id,statistics'
            ).execute()
            
            # 3. අලුත්ම Views/Likes ටික Cloud Database එකේ `video_stats_history` වගුවට දැමීම
            with db_engine.begin() as connection:
                for item in video_response.get('items', []):
                    v_id = item['id']
                    stats = item.get('statistics', {})
                    
                    # ⚠️ ON CONFLICT සහ UPDATE කොටස් fetch_timestamp එකට අනුව සකස් කර ඇත
                    connection.execute(text("""
                        INSERT INTO video_stats_history (video_id, view_count, like_count, comment_count)
                        VALUES (:v_id, :views, :likes, :comments)
                        ON CONFLICT (video_id, fetch_timestamp) 
                        DO UPDATE SET 
                            view_count = EXCLUDED.view_count,
                            like_count = EXCLUDED.like_count,
                            comment_count = EXCLUDED.comment_count;
                    """), {
                        'v_id': v_id, 
                        'views': int(stats.get('viewCount', 0)), 
                        'likes': int(stats.get('likeCount', 0)), 
                        'comments': int(stats.get('commentCount', 0))
                    })
                    updated_count += 1
                    
        except Exception as e:
            print(f"❌ Error updating batch starting at index {i}: {e}")
            continue

    print(f"🎉 [SUCCESS] Daily Stats Feed completed! Updated {updated_count} videos in Neon Cloud with UTC Time.")

if __name__ == "__main__":
    run_daily_stats_updater()