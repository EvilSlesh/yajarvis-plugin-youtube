use crate::remote::{SearchItem, SearchPage, Track, valid_id, video_id};
use jarvis_home_common::save;
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::time::timeout;

const CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const CACHE_LIMIT: usize = 256;
const SUGGESTION_LIMIT: usize = 3;
const DURATION_TOLERANCE: i64 = 10;

#[derive(Clone, Debug, Default, Serialize)]
pub struct Replacement {
    pub id: String,
    title: String,
    author: String,
    #[serde(skip)]
    needs_confirmation: bool,
}

#[derive(Clone, Debug)]
struct CacheEntry {
    checked: Instant,
    candidates: Vec<Replacement>,
}

pub struct Uncensored {
    cache: Mutex<HashMap<String, CacheEntry>>,
    path: PathBuf,
    marks: std::sync::Mutex<Result<BTreeMap<String, Option<String>>, String>>,
}

impl Uncensored {
    pub fn new(data: &Path) -> Self {
        let path = data.join("youtube-censored.json");
        let marks = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| error.to_string()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
            Err(error) => Err(error.to_string()),
        };
        Self {
            cache: Mutex::default(),
            path,
            marks: std::sync::Mutex::new(marks),
        }
    }

    pub fn mark(&self, id: &str) -> Option<Option<String>> {
        self.marks.lock().unwrap().as_ref().ok()?.get(id).cloned()
    }

    pub fn marks(&self) -> Result<BTreeMap<String, Option<String>>, String> {
        self.marks
            .lock()
            .unwrap()
            .clone()
            .map_err(|error| format!("Не удалось прочитать отметки: {error}"))
    }

    pub fn set_mark(&self, id: &str, marked: bool, replacement: &str) -> Result<(), String> {
        let replacement = replacement.trim();
        let replacement = if marked && !replacement.is_empty() {
            Some(
                video_id(replacement)
                    .or_else(|| valid_id(replacement).then(|| replacement.to_owned()))
                    .filter(|replacement| replacement != id)
                    .ok_or("Укажите ссылку или ID другого видео YouTube")?,
            )
        } else {
            None
        };
        let mut cache = self.cache.lock().unwrap();
        let mut marks = self.marks.lock().unwrap();
        let current = marks
            .as_mut()
            .map_err(|error| format!("Не удалось прочитать отметки: {error}"))?;
        let mut next = current.clone();
        if marked {
            next.insert(id.to_owned(), replacement);
        } else {
            next.remove(id);
        }
        save(
            &self.path,
            &serde_json::to_vec(&next).map_err(|error| error.to_string())?,
        )?;
        *current = next;
        cache.remove(id);
        Ok(())
    }

    pub fn suggestions(&self, id: &str) -> Option<Vec<Replacement>> {
        self.cache
            .lock()
            .unwrap()
            .get(id)
            .filter(|entry| entry.checked.elapsed() < CACHE_TTL)
            .map(|entry| entry.candidates.clone())
    }

    pub async fn find(
        &self,
        track: &Track,
        duration: f64,
        search_songs: impl AsyncFnOnce(String) -> Result<SearchPage, String>,
        search_videos: impl AsyncFnOnce(String) -> Result<SearchPage, String>,
    ) -> Option<Replacement> {
        if let Some(id) = self.mark(&track.id)? {
            return (valid_id(&id) && id != track.id).then_some(Replacement {
                id,
                ..Default::default()
            });
        }
        let title = normalize_title(&track.title);
        let artist = artist_name(&track.author);
        if title.is_empty() || artist.is_empty() || !duration.is_finite() || duration <= 0.0 {
            return None;
        }

        if let Some(candidates) = self.suggestions(&track.id) {
            return automatic_candidate(&candidates);
        }

        let query = format!("{title} {artist}");
        log::info!("YouTube: автопоиск версии без цензуры для {}", track.id);
        let songs = timeout(
            Duration::from_secs(3),
            search_songs(format!("{query} explicit")),
        )
        .await;
        let mut candidates = songs
            .as_ref()
            .ok()
            .and_then(|result| result.as_ref().ok())
            .map(|page| choose_candidate(&page.items, track, duration))
            .unwrap_or_default();
        if candidates.is_empty() {
            let Ok(Ok(page)) = timeout(Duration::from_secs(5), search_videos(query)).await else {
                log::debug!("YouTube: поиск версии без цензуры среди видео не удался");
                return None;
            };
            candidates = choose_video(&page.items, track, duration);
            if candidates.is_empty() && !matches!(songs, Ok(Ok(_))) {
                return None;
            }
        }

        let mut cache = self.cache.lock().unwrap();
        if self.mark(&track.id) != Some(None) {
            return None;
        }
        if cache.len() >= CACHE_LIMIT {
            if let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, entry)| entry.checked)
                .map(|(id, _)| id.clone())
            {
                cache.remove(&oldest);
            }
        }
        let replacement = automatic_candidate(&candidates);
        cache.insert(
            track.id.clone(),
            CacheEntry {
                checked: Instant::now(),
                candidates,
            },
        );
        replacement
    }
}

fn automatic_candidate(candidates: &[Replacement]) -> Option<Replacement> {
    candidates
        .first()
        .filter(|item| !item.needs_confirmation)
        .cloned()
}

fn ranked_candidates(mut matches: Vec<(bool, u64, &SearchItem)>) -> Vec<Replacement> {
    matches.sort_by_key(|(unlabeled, delta, _)| (*unlabeled, *delta));
    matches
        .into_iter()
        .take(SUGGESTION_LIMIT)
        .map(|(needs_confirmation, _, item)| Replacement {
            id: item.id.clone(),
            title: item.title.clone(),
            author: item.author.clone(),
            needs_confirmation,
        })
        .collect()
}

fn choose_candidate(items: &[SearchItem], original: &Track, duration: f64) -> Vec<Replacement> {
    let original_title = normalize_title(&original.title);
    let original_author = normalize(artist_name(&original.author));
    let original_duration = duration.round() as i64;

    ranked_candidates(
        items
            .iter()
            .filter(|item| item.kind == "track" && item.is_explicit && item.id != original.id)
            .filter_map(|item| {
                let item_duration = parse_duration(&item.duration)?;
                if (item_duration - original_duration).abs() > DURATION_TOLERANCE
                    || normalize_title(&item.title) != original_title
                    || !same_artist(&item.author, &original_author)
                {
                    return None;
                }
                Some((false, item_duration.abs_diff(original_duration), item))
            })
            .collect(),
    )
}

fn choose_video(items: &[SearchItem], original: &Track, duration: f64) -> Vec<Replacement> {
    let title = normalize_title(&original.title);
    let artist = normalize(artist_name(&original.author));
    let duration = duration.round() as i64;

    ranked_candidates(
        items
            .iter()
            .filter(|item| {
                item.kind == "video"
                    && !item.is_short
                    && valid_id(&item.id)
                    && item.id != original.id
            })
            .filter_map(|item| {
                let delta = parse_duration(&item.duration)?.abs_diff(duration);
                if delta > DURATION_TOLERANCE as u64 {
                    return None;
                }
                let lower = item.title.trim().to_lowercase();
                let mut song = lower.as_str();
                let mut labeled = false;
                while let Some((base, suffix)) = song.rsplit_once(['(', '[']) {
                    let Some(suffix) = suffix.strip_suffix([')', ']']) else {
                        break;
                    };
                    let suffix = suffix.trim();
                    if matches!(suffix, "uncensored" | "без цензуры") {
                        labeled = true;
                    } else if !suffix.starts_with("prod.") && !suffix.starts_with("prod by ") {
                        break;
                    }
                    song = base.trim_end();
                }
                for suffix in [" - uncensored", " - без цензуры"] {
                    if let Some(base) = song.strip_suffix(suffix) {
                        song = base;
                        labeled = true;
                    }
                }

                let from_artist = same_artist(&item.author, &artist);
                let matches = (from_artist && normalize(song) == title)
                    || song
                        .split_once(['-', '–', '—'])
                        .is_some_and(|(prefix, song)| {
                            let prefix = normalize(prefix);
                            normalize(song) == title
                                && (prefix == artist
                                    || (from_artist
                                        && !prefix.is_empty()
                                        && artist
                                            .strip_suffix(&prefix)
                                            .is_some_and(|rest| rest.ends_with(' '))))
                        });
                matches.then_some((!labeled, delta, item))
            })
            .collect(),
    )
}

fn normalize(value: &str) -> String {
    value
        .chars()
        .filter(|ch| ch.is_alphanumeric() || ch.is_whitespace())
        .flat_map(char::to_lowercase)
        .map(|ch| if ch == 'ё' { 'е' } else { ch })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn normalize_title(value: &str) -> String {
    let mut value = value.to_lowercase();
    for suffix in [
        "(clean)",
        "[clean]",
        "(edited)",
        "[edited]",
        "(radio edit)",
        "[radio edit]",
    ] {
        value = value.replace(suffix, "");
    }
    normalize(&value)
}

fn same_artist(candidate: &str, original: &str) -> bool {
    let candidate = normalize(artist_name(candidate));
    candidate == original || candidate.starts_with(&format!("{original} "))
}

fn artist_name(author: &str) -> &str {
    author
        .trim()
        .strip_suffix(" - Topic")
        .unwrap_or(author.trim())
}

fn parse_duration(value: &str) -> Option<i64> {
    let parts: Vec<_> = value
        .split(':')
        .map(|part| part.parse::<i64>().ok())
        .collect();
    match parts.as_slice() {
        [Some(minutes), Some(seconds)] => Some(minutes * 60 + seconds),
        [Some(hours), Some(minutes), Some(seconds)] => Some(hours * 3600 + minutes * 60 + seconds),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{Uncensored, choose_candidate, normalize, normalize_title, parse_duration};
    use crate::remote::{SearchItem, SearchPage, Track};

    #[tokio::test]
    async fn searches_only_marked_tracks_without_a_manual_replacement() {
        let dir = std::env::temp_dir().join(format!(
            "jarvis-censored-search-test-{}",
            hex::encode(jarvis_home_common::random::<8>().unwrap())
        ));
        let marks = Uncensored::new(&dir);
        let track = Track {
            id: "original123".into(),
            title: "Song".into(),
            author: "Artist".into(),
        };
        let unused = async |_| -> Result<SearchPage, String> { panic!("unexpected search") };
        assert!(marks.find(&track, 120.0, unused, unused).await.is_none());
        marks.set_mark(&track.id, true, "").unwrap();
        let matched = marks
            .find(
                &track,
                120.0,
                async |query| {
                    assert_eq!(query, "song Artist explicit");
                    Ok(SearchPage {
                        items: vec![SearchItem {
                            kind: "track".into(),
                            id: "explicit123".into(),
                            title: "Song".into(),
                            author: "Artist".into(),
                            duration: "2:00".into(),
                            is_explicit: true,
                            ..Default::default()
                        }],
                        ..Default::default()
                    })
                },
                unused,
            )
            .await
            .unwrap();
        assert_eq!(matched.id, "explicit123");
        assert_eq!(
            marks.find(&track, 120.0, unused, unused).await.unwrap().id,
            "explicit123"
        );
        marks.set_mark(&track.id, true, "alternate12").unwrap();
        assert_eq!(
            marks.find(&track, 120.0, unused, unused).await.unwrap().id,
            "alternate12"
        );
        marks.set_mark(&track.id, false, "").unwrap();
        assert!(marks.find(&track, 120.0, unused, unused).await.is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn offers_unlabeled_videos_and_plays_only_confirmed_or_labeled_matches() {
        let dir = std::env::temp_dir().join(format!(
            "jarvis-censored-video-test-{}",
            hex::encode(jarvis_home_common::random::<8>().unwrap())
        ));
        let marks = Uncensored::new(&dir);
        let no_songs = async |_| Ok(SearchPage::default());
        let unused = async |_| -> Result<SearchPage, String> { panic!("unexpected search") };

        for (original, title, artist, duration, target, video_title, channel) in [
            (
                "y6lDQfLIioU",
                "ночь",
                "лиззз - Topic",
                "2:11",
                "Vzy7u7I6Z0U",
                "лиззз - ночь",
                "pixelfeelings",
            ),
            (
                "WOBqcF6PW_8",
                "Почему ты еще не фанат?",
                "Серега Пират - Topic",
                "2:44",
                "apWlgn-nrEE",
                "пират - почему ты еще не фанат (Prod.IOF)",
                "СЕРЕГА ПИРАТ МУЗЫКА",
            ),
        ] {
            let track = Track {
                id: original.into(),
                title: title.into(),
                author: artist.into(),
            };
            let video = SearchItem {
                kind: "video".into(),
                id: target.into(),
                title: video_title.into(),
                author: channel.into(),
                duration: duration.into(),
                ..Default::default()
            };
            let seconds = parse_duration(duration).unwrap() as f64;
            marks.set_mark(original, true, "").unwrap();
            let found = marks
                .find(&track, seconds, no_songs, async |query| {
                    assert!(!query.ends_with("explicit"));
                    Ok(SearchPage {
                        items: vec![
                            SearchItem {
                                id: "cover123456".into(),
                                title: format!("{video_title} (кавер)"),
                                ..video.clone()
                            },
                            SearchItem {
                                id: "alternate12".into(),
                                duration: if duration == "2:11" { "2:16" } else { "2:49" }.into(),
                                ..video.clone()
                            },
                            video.clone(),
                        ],
                        ..Default::default()
                    })
                })
                .await;
            assert!(found.is_none());
            let suggestions = marks.suggestions(original).unwrap();
            assert_eq!(suggestions.len(), 2);
            assert_eq!(suggestions[0].id, target);
            assert_eq!(suggestions[1].id, "alternate12");
            assert!(marks.find(&track, seconds, unused, unused).await.is_none());
            marks.set_mark(original, true, target).unwrap();
            assert!(marks.suggestions(original).is_none());
            assert_eq!(
                marks
                    .find(&track, seconds, unused, unused)
                    .await
                    .unwrap()
                    .id,
                target
            );

            marks.set_mark(original, true, "").unwrap();
            let labeled = SearchItem {
                title: format!("{video_title} (без цензуры)"),
                ..video
            };
            let found = marks
                .find(&track, seconds, no_songs, async |_| {
                    Ok(SearchPage {
                        items: vec![labeled],
                        ..Default::default()
                    })
                })
                .await;
            assert_eq!(found.unwrap().id, target);
            assert_eq!(marks.suggestions(original).unwrap()[0].id, target);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn remembers_and_removes_censored_marks_across_restarts() {
        let dir = std::env::temp_dir().join(format!(
            "jarvis-censored-test-{}",
            hex::encode(jarvis_home_common::random::<8>().unwrap())
        ));
        let marks = Uncensored::new(&dir);
        marks.set_mark("original123", true, "").unwrap();
        assert_eq!(Uncensored::new(&dir).mark("original123"), Some(None));
        assert!(marks.set_mark("original123", true, "original123").is_err());
        marks
            .set_mark("original123", true, "https://youtu.be/explicit123")
            .unwrap();
        let reopened = Uncensored::new(&dir);
        assert_eq!(
            reopened.mark("original123"),
            Some(Some("explicit123".into()))
        );
        reopened.set_mark("original123", false, "").unwrap();
        assert_eq!(Uncensored::new(&dir).mark("original123"), None);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn normalizes_titles_for_matching() {
        assert_eq!(normalize_title("Track (Clean)"), "track");
        assert_eq!(normalize("  Мой   трек  "), "мой трек");
    }

    #[test]
    fn parses_short_and_long_durations() {
        assert_eq!(parse_duration("3:42"), Some(222));
        assert_eq!(parse_duration("1:03:42"), Some(3822));
        assert_eq!(parse_duration("live"), None);
    }

    #[test]
    fn chooses_only_explicit_same_song_with_close_duration() {
        let original = Track {
            id: "original123".into(),
            title: "Song (Clean)".into(),
            author: "Artist".into(),
        };
        let candidate = SearchItem {
            kind: "track".into(),
            id: "explicit123".into(),
            title: "Song".into(),
            author: "Artist".into(),
            duration: "3:42".into(),
            is_explicit: true,
            ..Default::default()
        };
        assert_eq!(
            choose_candidate(&[candidate], &original, 222.0)[0].id,
            "explicit123"
        );
    }
}
