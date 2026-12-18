// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package scanner

var knownMQLOperators = map[string]bool{
	// Query comparison, logical, element, evaluation, geospatial, array, bitwise
	"$eq": true, "$gt": true, "$gte": true, "$in": true, "$lt": true, "$lte": true, "$ne": true, "$nin": true,
	"$and": true, "$not": true, "$nor": true, "$or": true,
	"$exists": true, "$type": true,
	"$expr": true, "$jsonSchema": true, "$mod": true, "$regex": true, "$options": true, "$text": true, "$search": true,
	"$language": true, "$caseSensitive": true, "$diacriticSensitive": true, "$where": true, "$comment": true,
	"$geoIntersects": true, "$geoWithin": true, "$near": true, "$nearSphere": true, "$geometry": true,
	"$maxDistance": true, "$minDistance": true, "$box": true, "$center": true, "$centerSphere": true, "$polygon": true, "$uniqueDocs": true,
	"$all": true, "$elemMatch": true, "$size": true,
	"$bitsAllClear": true, "$bitsAllSet": true, "$bitsAnyClear": true, "$bitsAnySet": true,
	"$meta": true, "$slice": true, "$natural": true, "$hint": true, "$orderby": true,
	// Update operators
	"$currentDate": true, "$inc": true, "$min": true, "$max": true, "$mul": true, "$rename": true,
	"$set": true, "$setOnInsert": true, "$unset": true,
	"$addToSet": true, "$pop": true, "$pull": true, "$push": true, "$pullAll": true,
	"$each": true, "$position": true, "$sort": true, "$bit": true,
	// Aggregation stages
	"$addFields": true, "$bucket": true, "$bucketAuto": true, "$changeStream": true, "$collStats": true,
	"$count": true, "$currentOp": true, "$densify": true, "$documents": true, "$facet": true, "$fill": true,
	"$geoNear": true, "$graphLookup": true, "$group": true, "$indexStats": true, "$limit": true,
	"$listLocalSessions": true, "$listSampledQueries": true, "$listSearchIndexes": true, "$listSessions": true,
	"$lookup": true, "$match": true, "$merge": true, "$out": true, "$planCacheStats": true, "$project": true,
	"$redact": true, "$replaceRoot": true, "$replaceWith": true, "$sample": true, "$searchMeta": true,
	"$setWindowFields": true, "$shardedDataDistribution": true, "$skip": true, "$sortByCount": true,
	"$unionWith": true, "$unwind": true, "$vectorSearch": true,
	// Aggregation expressions & accumulators
	"$abs": true, "$accumulator": true, "$acos": true, "$acosh": true, "$add": true, "$allElementsTrue": true,
	"$anyElementTrue": true, "$arrayElemAt": true, "$arrayToObject": true, "$asin": true, "$asinh": true,
	"$atan": true, "$atan2": true, "$atanh": true, "$avg": true, "$binarySize": true, "$bitAnd": true,
	"$bitNot": true, "$bitOr": true, "$bitXor": true, "$bottom": true, "$bottomN": true, "$bsonSize": true,
	"$ceil": true, "$cmp": true, "$concat": true, "$concatArrays": true, "$cond": true, "$convert": true,
	"$cos": true, "$cosh": true, "$covariancePop": true, "$covarianceSamp": true, "$dateAdd": true,
	"$dateDiff": true, "$dateFromParts": true, "$dateFromString": true, "$dateSubtract": true,
	"$dateToParts": true, "$dateToString": true, "$dateTrunc": true, "$dayOfMonth": true, "$dayOfWeek": true,
	"$dayOfYear": true, "$degreesToRadians": true, "$denseRank": true, "$derivative": true, "$divide": true,
	"$documentNumber": true, "$exp": true, "$expMovingAvg": true, "$filter": true, "$first": true, "$firstN": true,
	"$floor": true, "$function": true, "$getField": true, "$hour": true, "$ifNull": true, "$indexOfArray": true,
	"$indexOfBytes": true, "$indexOfCP": true, "$integral": true, "$isArray": true, "$isNumber": true,
	"$isoDayOfWeek": true, "$isoWeek": true, "$isoWeekYear": true, "$last": true, "$lastN": true, "$let": true,
	"$linearFill": true, "$literal": true, "$ln": true, "$locf": true, "$log": true, "$log10": true, "$ltrim": true,
	"$map": true, "$maxN": true, "$median": true, "$mergeObjects": true, "$millisecond": true, "$minN": true,
	"$minute": true, "$month": true, "$multiply": true, "$objectToArray": true, "$percentile": true, "$pow": true,
	"$radiansToDegrees": true, "$rand": true, "$range": true, "$rank": true, "$reduce": true, "$regexFind": true,
	"$regexFindAll": true, "$regexMatch": true, "$replaceAll": true, "$replaceOne": true, "$reverseArray": true,
	"$round": true, "$rtrim": true, "$sampleRate": true, "$second": true, "$setDifference": true, "$setEquals": true,
	"$setField": true, "$setIntersection": true, "$setIsSubset": true, "$setUnion": true, "$shift": true,
	"$sin": true, "$sinh": true, "$sortArray": true, "$split": true, "$sqrt": true, "$stdDevPop": true,
	"$stdDevSamp": true, "$strLenBytes": true, "$strLenCP": true, "$strcasecmp": true, "$substr": true,
	"$substrBytes": true, "$substrCP": true, "$subtract": true, "$sum": true, "$switch": true, "$tan": true,
	"$tanh": true, "$toBool": true, "$toDate": true, "$toDecimal": true, "$toDouble": true, "$toHashedIndexKey": true,
	"$toInt": true, "$toLong": true, "$toLower": true, "$toObjectId": true, "$toString": true, "$toUpper": true,
	"$top": true, "$topN": true, "$trim": true, "$trunc": true, "$tsIncrement": true, "$tsSecond": true,
	"$unsetField": true, "$week": true, "$year": true, "$zip": true,
	// System variables
	"$$NOW": true, "$$CLUSTER_TIME": true, "$$CLUSTERTIME": true, "$$ROOT": true, "$$CURRENT": true, "$$REMOVE": true,
	"$$DESCEND": true, "$$PRUNE": true, "$$KEEP": true, "$$SEARCH_META": true, "$$USER_ROLES": true,
}

// IsKnownMQLOperator reports whether tok is a standard MongoDB query, update,
// aggregation operator, or system variable.
func IsKnownMQLOperator(tok string) bool {
	return knownMQLOperators[tok]
}
