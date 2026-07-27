import logging 

logger = logging.getLogger(__name__)
table = "yt_api"


def insert_rows(cur, conn, schema, row):
    try:
        cur.execute(
            f'''INSERT INTO {schema}.{table}("video_id","title","publishedAt","duration","viewcount","likecount","commentcount")
            VALUES (%(video_id)s,%(title)s,%(publishedAt)s,%(duration)s,%(viewcount)s,%(likecount)s,%(commentcount)s);''', row
        )
        conn.commit()
        logger.info(f"inserted row with video_id: {row['video_id']}")

    except Exception as e:
        logger.error(f"error inserting row with video_id: {row['video_id']} - {e}")
        raise e


def update_rows(cur, conn, schema, row):
    try:
        cur.execute(
            f'''
            UPDATE {schema}.{table}
            SET "title" = %(title)s,
                "publishedAt" = %(publishedAt)s,
                "duration" = %(duration)s,
                "viewcount" = %(viewcount)s,
                "likecount" = %(likecount)s,
                "commentcount" = %(commentcount)s
            WHERE "video_id" = %(video_id)s;
            ''', row
        )
        conn.commit()
        logger.info(f"updated row with video_id: {row['video_id']}")

    except Exception as e:
        logger.error(f"error updating row with video_id: {row['video_id']} - {e}")
        raise e


def delete_rows(cur, conn, schema, ids_to_delete):
    try:
        ids_str = f'''({','.join(f"'{id}'" for id in ids_to_delete)})'''

        cur.execute(
            f'''
            DELETE FROM {schema}.{table}
            WHERE "video_id" IN {ids_str};
            '''
        )
        conn.commit()
        logger.info(f'deleted rows with video_id: {ids_str}')

    except Exception as e:
        logger.error(f'error deleting rows with video_id: {ids_str} - {e}')
        raise e