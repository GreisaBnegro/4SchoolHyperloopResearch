{-# LANGUAGE OverloadedStrings #-}

-- Imports
import Control.Concurrent.Async
import Network.HTTP.Simple
import qualified Data.ByteString.Lazy.Char8 as L8
import Data.Aeson
import Data.Text (Text, unpack)
import Control.Exception (SomeException, try)
import Data.Maybe (mapMaybe)
import Data.Time (getCurrentTime, formatTime, defaultTimeLocale, parseTimeM, Day)
import Text.HTML.TagSoup
import Text.XML.Light.Input (parseXMLDoc)
import Text.XML.Light.Proc (findElements)
import Text.XML.Light (Element, findElement, unqual, strContent)
import Data.List (isInfixOf, nub, sortOn, groupBy)
import Data.Char (toLower)
import qualified Data.Csv as Csv
import qualified Data.Vector as V
import qualified Data.ByteString.Lazy as BL
import qualified Data.Map as Map
import Data.Function (on)

-- -----------------------------
-- 1️⃣ Data type
-- -----------------------------
data NewsItem = NewsItem
  { source  :: String
  , title   :: String
  , content :: String
  , date    :: String
  , summary :: String
  , score   :: Int
  , tags    :: [String]
  } deriving (Show)

-- CSV instance
instance Csv.ToNamedRecord NewsItem where
    toNamedRecord item = Csv.namedRecord
        [ "source" Csv..= source item
        , "title" Csv..= title item
        , "content" Csv..= content item
        , "date" Csv..= date item
        , "summary" Csv..= summary item
        , "score" Csv..= score item
        , "tags" Csv..= tags item
        ]

instance Csv.DefaultOrdered NewsItem where
    headerOrder _ = Csv.header ["source","title","content","date","summary","score","tags"]

-- -----------------------------
-- 2️⃣ Fetch URL
-- -----------------------------
fetchURL :: String -> IO (Maybe L8.ByteString)
fetchURL url = do
    request <- parseRequest url
    result <- try $ httpLBS request :: IO (Either SomeException (Response L8.ByteString))
    case result of
        Left err -> do
            putStrLn $ "Failed to fetch " ++ url ++ ": " ++ show err
            return Nothing
        Right r -> return $ Just (getResponseBody r)

fetchAll :: [String] -> IO [Maybe L8.ByteString]
fetchAll = mapConcurrently fetchURL

-- -----------------------------
-- 3️⃣ Wikipedia fetch
-- -----------------------------
data WikiResult = WikiResult
  { wTitle :: String
  , wSnippet :: String
  } deriving (Show)

instance FromJSON WikiResult where
  parseJSON = withObject "WikiResult" $ \o -> do
    t <- o .: "title"
    s <- o .: "snippet"
    return WikiResult { wTitle = t, wSnippet = s }

parseWikiJSON :: L8.ByteString -> [WikiResult]
parseWikiJSON bs =
  case decode bs of
    Just (Object o) -> case Map.lookup "query" o of
        Just (Object qo) -> case Map.lookup "search" qo of
            Just (Array arr) -> mapMaybe (parseMaybe parseJSON) (V.toList arr)
            _ -> []
        _ -> []
    _ -> []

fetchWikipedia :: String -> Int -> IO [WikiResult]
fetchWikipedia query limit = do
    let url = "https://en.wikipedia.org/w/api.php?action=query&list=search&format=json"
              ++ "&srsearch=" ++ query ++ "&srlimit=" ++ show limit
    result <- try $ httpLBS =<< parseRequest url :: IO (Either SomeException (Response L8.ByteString))
    case result of
      Left err -> do
          putStrLn $ "Wikipedia fetch failed: " ++ show err
          return []
      Right response -> return $ parseWikiJSON $ getResponseBody response

fetchMultipleWikipedia :: [String] -> Int -> IO [[WikiResult]]
fetchMultipleWikipedia queries limit = mapConcurrently (\q -> fetchWikipedia q limit) queries

-- -----------------------------
-- 4️⃣ HTML news parser
-- -----------------------------
extractParagraphs :: L8.ByteString -> [String]
extractParagraphs html = 
    let tags = parseTags html
    in [innerText p | p <- sections (~== "<p>") tags]

filterKeyword :: String -> [String] -> [String]
filterKeyword keyword paragraphs = 
    filter (\p -> map toLower keyword `isInfixOf` map toLower p) paragraphs

newsItemsFromHTML :: String -> String -> L8.ByteString -> [NewsItem]
newsItemsFromHTML url timestamp html =
    let paragraphs = extractParagraphs html
        filtered = filterKeyword "hyperloop" paragraphs
    in [NewsItem url "News Article" p timestamp p 0 [] | p <- filtered]

-- -----------------------------
-- 5️⃣ RSS parser
-- -----------------------------
parseRSS :: String -> L8.ByteString -> String -> [NewsItem]
parseRSS feedUrl xml timestamp =
    case parseXMLDoc xml of
        Just doc ->
            let items = findElements (unqual "item") doc
            in mapMaybe (rssItem feedUrl timestamp) items
        Nothing -> []

rssItem :: String -> String -> Element -> Maybe NewsItem
rssItem feedUrl timestamp el = do
    let t = strContent <$> findElement (unqual "title") el
    let d = strContent <$> findElement (unqual "description") el
    case (t, d) of
        (Just title', Just desc) -> Just $ NewsItem feedUrl title' desc timestamp desc 0 []
        _ -> Nothing

-- -----------------------------
-- 6️⃣ Filtering by year & keywords
-- -----------------------------
filterByYearAndKeywords :: [NewsItem] -> Int -> [String] -> [NewsItem]
filterByYearAndKeywords items minYear keywords =
    filter isValid items
  where
    isValid item =
      case parseTimeM True defaultTimeLocale "%Y-%m-%d" (take 10 $ date item) :: Maybe Day of
        Just day -> let y = read (formatTime defaultTimeLocale "%Y" day) :: Int
                        contentLower = map toLower (content item)
                    in y >= minYear && any (\k -> map toLower k `isInfixOf` contentLower) keywords
        Nothing -> False

-- -----------------------------
-- 7️⃣ Tagging, clustering, alerts
-- -----------------------------
tagItem :: [String] -> NewsItem -> NewsItem
tagItem keywords item =
    let foundTags = filter (\k -> map toLower k `isInfixOf` map toLower (content item)) keywords
    in item { tags = foundTags, score = length foundTags }

clusterByTag :: [NewsItem] -> Map.Map String [NewsItem]
clusterByTag items =
    let taggedItems = concatMap (\item -> map (\tag -> (tag, item)) (tags item)) items
    in Map.fromListWith (++) taggedItems

generateAlerts :: Map.Map String [NewsItem] -> [(String, Int)]
generateAlerts clusters =
    [ (tag, length items) | (tag, items) <- Map.toList clusters, length items >= 3 ]

-- -----------------------------
-- 8️⃣ CSV save
-- -----------------------------
saveDataset :: FilePath -> [NewsItem] -> IO ()
saveDataset filename items = do
    let csvData = Csv.encodeDefaultOrderedByName items
    BL.writeFile filename csvData
    putStrLn $ "Saved " ++ show (length items) ++ " entries to " ++ filename

-- -----------------------------
-- 9️⃣ Main pipeline
-- -----------------------------
main :: IO ()
main = do
    timestamp <- formatTime defaultTimeLocale "%Y-%m-%d" <$> getCurrentTime
    let minYear = 2025
    let keywords = ["hyperloop", "maglev", "transport", "pod", "capsules",
                    "propulsion", "levitation", "system", "control", "communication",
                    "energy", "efficiency", "sustainability", "scientific", "project", "research", "vacuum"]

    -- URLs
    let newsUrls = ["https://www.technologyreview.com/", "https://www.theverge.com/transportation"]
    let rssUrls  = ["https://www.technologyreview.com/feed/", "https://www.theverge.com/rss/index.xml"]
    let wikiQueries = ["Hyperloop", "Maglev train"]

    -- Async fetch
    newsResults <- fetchAll newsUrls
    rssResults  <- fetchAll rssUrls
    wikiResultsNested <- fetchMultipleWikipedia wikiQueries 5

    -- Parse results
    let newsItems = concat [ newsItemsFromHTML url timestamp html | (url, Just html) <- zip newsUrls newsResults ]
    let rssItems = concat [ parseRSS url xml timestamp | (url, Just xml) <- zip rssUrls rssResults ]
    let wikiItems = concatMap (map (\w -> NewsItem
                                        "Wikipedia"
                                        (wTitle w)
                                        (wSnippet w)
                                        timestamp
                                        (wSnippet w)
                                        0
                                        [])) wikiResultsNested

    -- Combine all
    let allItems = newsItems ++ rssItems ++ wikiItems

    -- Filter
    let finalItems = filterByYearAndKeywords allItems minYear keywords

    -- Tag items
    let taggedItems = map (tagItem keywords) finalItems

    -- Cluster by tags
    let clusters = clusterByTag taggedItems

    -- Generate alerts
    let alerts = generateAlerts clusters
    mapM_ (\(tag, count) -> putStrLn $ "⚠️ Alert: Cluster '" ++ tag ++ "' has " ++ show count ++ " items.") alerts

    -- Save CSV
    saveDataset "hyperloop_global_haskell_tagged.csv" taggedItems

    putStrLn $ "✅ Pipeline completed. Found " ++ show (length taggedItems) ++ " relevant items."
